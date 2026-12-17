// Child processes are required to establish stderr and process-exit behavior
// at the program boundary (a caught Rust panic would not prove exit status).
import assert from 'node:assert/strict';
import { closeSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';

const tests = dirname(fileURLToPath(import.meta.url));
const root = resolve(tests, '..');
const purustBin = process.env.PURUST_BIN || resolve(root, '../purust/bin/purust');
const directory = mkdtempSync(join(tmpdir(), 'purust-aff-errors-'));

function run(command, args, options = {}) {
  const result = spawnSync(command, args, {
    cwd: root,
    encoding: 'utf8',
    timeout: 120000,
    maxBuffer: 16 * 1024 * 1024,
    env: { ...process.env, RUST_BACKTRACE: '0' },
    ...options,
  });
  assert.ok(!result.error && !result.signal, result.error?.message ?? result.signal);
  return result;
}

function checked(command, args, options = {}) {
  const result = run(command, args, options);
  assert.equal(result.status, 0, `${command} ${args.join(' ')}\n${result.stdout}\n${result.stderr}`);
  return result.stdout;
}

try {
  const rust = join(directory, 'rust');
  checked(purustBin, ['--spago-test', '--main', 'Test.ErrorReporting', '--dev', '--out', rust]);
  const examples = join(rust, 'Purs_Test_ErrorReporting/examples');
  mkdirSync(examples, { recursive: true });
  writeFileSync(join(examples, 'errors.rs'), readFileSync(join(tests, 'error-reporting-driver.rs')));
  checked('cargo', ['build', '--manifest-path', join(rust, 'Cargo.toml'), '-p', 'Purs_Test_ErrorReporting', '--example', 'errors']);
  const binary = join(rust, 'target/debug/examples/errors');
  const scenarios = [
    { id: 0, status: 0, stdout: 'success\n', stderr: '' },
    { id: 1, status: 0, stdout: 'handled Aff\n', stderr: '' },
    { id: 2, status: 101, stdout: 'finalized Aff\n', stderr: 'ErreurΩ: échec 🚀 漢字\n' },
    { id: 3, status: 101, stdout: 'finalized Effect\n', stderr: 'ErreurEffet: effet 🌍\n' },
    { id: 4, status: 101, stdout: 'child finished\n', stderr: 'Error: synchronous main failure\n' },
    { id: 5, status: 101, stdout: '', panic: true },
    { id: 6, status: 101, stdout: '', panic: true },
    { id: 7, status: 0, stdout: 'handled Effect\n', stderr: '' },
  ];
  for (const scenario of scenarios) {
    const result = run(binary, [String(scenario.id)], { cwd: directory, timeout: 15000 });
    assert.equal(result.status, scenario.status, result.stderr);
    assert.equal(result.stdout, scenario.stdout);
    if (scenario.panic) {
      assert.equal(result.stderr.split('NATIVE_AFF_PANIC_SENTINEL').length - 1, 1);
      assert.ok(result.stderr.includes('panicked at') && !result.stderr.includes('Error:'));
    } else {
      assert.equal(result.stderr, scenario.stderr, `scenario ${scenario.id}: final error must be reported once, after cleanup`);
    }
    console.log(`scenario ${scenario.id}: passed`);
  }
  const readOnly = openSync(join(tests, 'error-reporting-driver.rs'), 'r');
  try {
    const result = run(binary, ['2', 'catch-outer'], { cwd: directory, timeout: 15000, stdio: ['ignore', 'pipe', readOnly] });
    assert.equal(result.status, 0);
    assert.equal(result.stdout, 'finalized Aff\noriginal error preserved\n');
  } finally {
    closeSync(readOnly);
  }
  console.log('9 error-reporting scenarios passed.');
} finally {
  rmSync(directory, { recursive: true, force: true });
}
