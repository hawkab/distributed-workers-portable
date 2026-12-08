// One coordinator owns the slots of a Node worker. Only open circuits need
// durable state. Tokens fence results from commands started before a failure.
export class CommandRoutes {
  constructor(store, now = Date.now) {
    this.store = store;
    this.now = now;
    this.open = store.data.open_routes ??= {};
    this.generations = new Map();
    this.probes = new Set();
    this.claims = new Set();
    this.claimWindow = 1;
    this.claimEpoch = {};
    this.contended = false;
  }

  // Admission starts before the gateway lease. All slots share the same
  // window. A recovering route admits a single real job as its probe.
  beginClaim(onlyRecovering) {
    const limit = onlyRecovering ? 1 : this.claimWindow;
    if (this.claims.size >= limit) {
      this.contended = true;
      return null;
    }
    const permit = {epoch: this.claimEpoch};
    this.claims.add(permit);
    return permit;
  }

  endClaim(permit, outcome) {
    if (!this.claims.delete(permit) || permit.epoch !== this.claimEpoch) return;
    if (outcome === 'transport') {
      this.claimWindow = 1;
      this.claimEpoch = {};
      this.contended = false;
    } else if (outcome === 'reachable' && this.contended) {
      this.claimWindow++;
      this.contended = false;
    }
  }

  available(id) {
    return !this.probes.has(id) && (this.open[id]?.retry_after_ms ?? 0) <= this.now();
  }

  recovering(id) {
    return Boolean(this.open[id]);
  }

  acquire(id) {
    if (!this.available(id)) return null;
    let generation = this.generations.get(id);
    if (!generation) this.generations.set(id, generation = {});
    const probe = this.recovering(id);
    if (probe) this.probes.add(id);
    return {id, generation, probe};
  }

  complete(ticket, outcome) {
    if (!ticket || ticket.done || this.generations.get(ticket.id) !== ticket.generation) return;
    ticket.done = true;
    const {id, probe} = ticket;
    if (probe) this.probes.delete(id);
    if (outcome === 'transport') {
      const failures = (this.open[id]?.failures ?? 0) + 1;
      const delay = Math.min(300000, 1000 * 2 ** Math.min(failures - 1, 9));
      this.open[id] = {failures, retry_after_ms: this.now() + delay};
    } else if (probe && outcome === 'reachable') {
      delete this.open[id];
    } else {
      return;
    }
    this.generations.delete(id);
    this.store.save();
  }
}
