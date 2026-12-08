import test from 'node:test';
import assert from 'node:assert/strict';
import {CommandRoutes} from '../node/command-routes.mjs';
import {ProxyPool} from '../node/proxy.mjs';

test('host shares transport cooldown, fences old completions and admits one recovery probe', () => {
  let time = 0;
  const store = {data: {}, save() {}};
  let routes = new CommandRoutes(store, () => time);
  const early = routes.acquire('route');
  const late = routes.acquire('route');
  routes.complete(early, 'transport');
  routes.complete(late, 'reachable');
  assert.equal(routes.acquire('route'), null);
  routes = new CommandRoutes(store, () => time);
  time = 1000;
  const probe = routes.acquire('route');
  assert.ok(probe.probe);
  assert.equal(routes.acquire('route'), null);
  routes.complete(probe, 'unknown');
  const next = routes.acquire('route');
  routes.complete(probe, 'unknown');
  assert.equal(routes.acquire('route'), null);
  routes.complete(next, 'transport');
  time += 1999;
  assert.equal(routes.acquire('route'), null);
  time++;
  routes.complete(routes.acquire('route'), 'reachable');
  assert.ok(routes.acquire('route'));
  assert.ok(routes.acquire('route'));
});

test('a due recovery probe yields to a ready route and resumes when needed', () => {
  let time = 0;
  const store = {data: {}, save() {}};
  const routes = new CommandRoutes(store, () => time);
  const pool = new ProxyPool({worker_id:'fixture', proxy:{mode:'required', selection:'sticky', servers:[
    'http://127.0.0.1:8001', 'http://127.0.0.1:8002'
  ]}}, store);
  const select = () => pool.select(id => routes.available(id), id => routes.recovering(id));
  const unstable = select();
  routes.complete(routes.acquire(unstable.id), 'transport');
  const stable = select();
  assert.notEqual(stable.id, unstable.id);
  time += 1000;
  assert.equal(routes.available(unstable.id), true);
  assert.equal(select().id, stable.id);
  routes.complete(routes.acquire(stable.id), 'transport');
  assert.equal(select().id, unstable.id);
  const probe = routes.acquire(unstable.id);
  assert.equal(probe.probe, true);
  assert.throws(select, /proxy_unavailable/);
  routes.complete(probe, 'reachable');
  assert.equal(select().id, unstable.id);
});

test('claims share one recovery permit; stale completions cannot reopen admission', () => {
  const routes = new CommandRoutes({data:{}, save(){}});
  const first = routes.beginClaim(true);
  for (let slot = 1; slot < 20; slot++) assert.equal(routes.beginClaim(true), null);
  routes.endClaim(first, 'reachable');
  const a = routes.beginClaim(false);
  const b = routes.beginClaim(false);
  assert.ok(a && b);
  assert.equal(routes.beginClaim(false), null);
  routes.endClaim(a, 'transport');
  assert.equal(routes.beginClaim(false), null);
  routes.endClaim(b, 'reachable');
  const regular = routes.beginClaim(false);
  assert.ok(regular);
  assert.equal(routes.beginClaim(false), null);
  routes.endClaim(regular); // empty / cancelled claim
  const probe = routes.beginClaim(true);
  assert.ok(probe);
  assert.equal(routes.beginClaim(true), null);
  routes.endClaim(regular, 'reachable'); // repeated cleanup is harmless
  assert.equal(routes.beginClaim(false), null);
  routes.endClaim(probe, 'unknown');
  assert.ok(routes.beginClaim(false));
});
