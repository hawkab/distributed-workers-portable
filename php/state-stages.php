<?php
declare(strict_types=1);

// The caller owns php-worker.lock and has decoded the current, committed state.
// A different pending result may still be recoverable from an interrupted save.
function fleet_prune_state_stages(string $directory, array $committed): int {
    $removed = 0;
    $canonical = $directory.'/state.json';
    if (is_link($canonical) || !is_file($canonical)) { return 0; }
    $committedAt = filemtime($canonical);
    if ($committedAt === false) { return 0; }
    foreach (glob($canonical.'.*', GLOB_NOSORT) ?: [] as $file) {
        if (!preg_match('/^state\.json\.[a-f0-9]{16}$/D', basename($file)) ||
            !is_file($file) || is_link($file)) { continue; }
        $stamp = filemtime($file);
        if ($stamp === false || $stamp > $committedAt) { continue; }
        $size = filesize($file);
        if ($size !== 0) {
            $bytes = file_get_contents($file);
            if ($bytes === false) { continue; }
            try { $staged = json_decode($bytes, true, 512, JSON_THROW_ON_ERROR); }
            catch (JsonException) { continue; }
            if ($staged !== $committed) { continue; }
        }
        if (unlink($file)) { ++$removed; }
    }
    return $removed;
}
