const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

class Range {
  constructor(sheet, row, col, rows = 1, cols = 1) { Object.assign(this, { sheet, row, col, rows, cols }); }
  getValues() { return Array.from({ length: this.rows }, (_, r) => Array.from({ length: this.cols }, (_, c) => this.sheet.data[this.row - 1 + r]?.[this.col - 1 + c] ?? '')); }
  getValue() { return this.getValues()[0][0]; }
  setValues(values) { values.forEach((line, r) => line.forEach((v, c) => { const rr = this.row - 1 + r, cc = this.col - 1 + c; while (this.sheet.data.length <= rr) this.sheet.data.push([]); this.sheet.data[rr][cc] = v; })); return this; }
  setValue(value) { return this.setValues([[value]]); }
  createTextFinder(value) { return { matchEntireCell: () => ({ findNext: () => { for (let r = 1; r < this.sheet.data.length; r++) if (String(this.sheet.data[r]?.[this.col - 1] ?? '') === String(value)) return { getRow: () => r + 1 }; return null; } }) }; }
}
class Sheet {
  constructor(name) { this.name = name; this.data = []; }
  getLastRow() { let n = this.data.length; while (n && this.data[n - 1].every(v => v === '' || v === undefined)) n--; return n; }
  getRange(r, c, nr, nc) { return new Range(this, r, c, nr, nc); }
  deleteRow(row) { this.data.splice(row - 1, 1); }
}
class Spreadsheet {
  constructor() { this.sheets = new Map(); }
  getSheetByName(name) { return this.sheets.get(name) || null; }
  insertSheet(name) { const s = new Sheet(name); this.sheets.set(name, s); return s; }
}

const spreadsheet = new Spreadsheet();
const lockStats = { waits: 0, releases: 0, acquire: true, lastWaitMs: 0 };
const context = {
  Date, JSON, String, Number, Math, isFinite,
  PropertiesService: { getScriptProperties: () => ({ getProperty: k => ({ UWP_API_TOKEN: 'test-secret', UWP_SPREADSHEET_ID: 'sheet-id' })[k] || null }) },
  SpreadsheetApp: { openById: id => { assert.equal(id, 'sheet-id'); return spreadsheet; } },
  getTestSheet: name => spreadsheet.getSheetByName(name),
  LockService: { getScriptLock: () => ({
    tryLock(ms) { lockStats.waits += 1; lockStats.lastWaitMs = ms; return lockStats.acquire; },
    hasLock: () => lockStats.acquire,
    releaseLock() { lockStats.releases += 1; }
  }) },
  ContentService: { MimeType: { JSON: 'application/json' }, createTextOutput: text => ({ text, setMimeType() { return this; } }) }
};
vm.createContext(context);
vm.runInContext(fs.readFileSync('apps_script/Code.gs', 'utf8'), context);
function call(action, extra = {}, token = 'test-secret') {
  const out = context.doPost({ postData: { contents: JSON.stringify({ action, token, ...extra }) } });
  return JSON.parse(out.text);
}

test('rejects unauthorized requests', () => assert.equal(call('ping', {}, 'bad').error, 'UNAUTHORIZED'));
test('action names reject non-string and blank values without coercion', () => {
  for (const action of [null, 123, true, '', '   ']) {
    const result = call(action);
    assert.equal(result.success, false);
    assert.equal(result.error, 'UNKNOWN_ACTION');
  }
  assert.equal(call('ping').status, 'CONNECTED');
});

test('ping and key-value persistence', () => {
  assert.equal(call('ping').status, 'CONNECTED');
  assert.equal(call('set', { key: 'alpha', value: { count: 7 } }).success, true);
  assert.deepEqual(JSON.parse(JSON.stringify(call('get', { key: 'alpha' }).value)), { count: 7 });
  assert.equal(call('delete', { key: 'alpha' }).deleted, true);
  assert.equal(call('get', { key: 'alpha' }).found, false);
});
test('only one owner can hold an unexpired lease', () => {
  assert.equal(call('lease_start', { task_id: 't1', owner: 'runner-a', lease_seconds: 180 }).valid, true);
  const denied = call('lease_start', { task_id: 't1', owner: 'runner-b', lease_seconds: 180 });
  assert.equal(denied.success, false);
  assert.equal(denied.error, 'LEASE_ALREADY_HELD');
});
test('heartbeat, check and release enforce lease ownership', () => {
  assert.equal(call('lease_check', { task_id: 't1', owner: 'runner-a' }).valid, true);
  assert.equal(call('lease_inspect', { task_id: 't1' }).active, true);
  assert.equal(call('lease_heartbeat', { task_id: 't1', owner: 'runner-a' }).valid, true);
  assert.equal(call('lease_release', { task_id: 't1', owner: 'runner-b' }).error, 'LEASE_OWNER_MISMATCH');
  assert.equal(call('lease_release', { task_id: 't1', owner: 'runner-a' }).released, true);
  assert.equal(call('lease_check', { task_id: 't1', owner: 'runner-a' }).valid, false);
  assert.equal(call('lease_inspect', { task_id: 't1' }).active, false);
});
test('expired lease can be acquired by a new owner', () => {
  const originalNow = Date.now;
  let now = 1_700_000_000_000;
  Date.now = () => now;
  try {
    assert.equal(call('lease_start', { task_id: 't-exp', owner: 'old', lease_seconds: 30 }).valid, true);
    now += 31_000;
    assert.equal(call('lease_start', { task_id: 't-exp', owner: 'new', lease_seconds: 30 }).owner, 'new');
  } finally { Date.now = originalNow; }
});


test('serializes each request through the Apps Script project lock', () => {
  const waitsBefore = lockStats.waits;
  const releasesBefore = lockStats.releases;
  assert.equal(call('ping').status, 'CONNECTED');
  assert.equal(lockStats.waits, waitsBefore + 1);
  assert.equal(lockStats.lastWaitMs, 15000);
  assert.equal(lockStats.releases, releasesBefore + 1);
});


test('versioned reads and compare-and-set reject stale revisions', () => {
  const first = call('get_versioned', { key: 'cas-key' });
  assert.equal(first.revision, 0);
  const saved = call('compare_and_set', { key: 'cas-key', expected_revision: 0, new_value: { count: 1 } });
  assert.equal(saved.updated, true);
  assert.equal(saved.revision, 1);
  const stale = call('compare_and_set', { key: 'cas-key', expected_revision: 0, new_value: { count: 99 } });
  assert.equal(stale.conflict, true);
  assert.equal(stale.revision, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(call('get_versioned', { key: 'cas-key' }).value)), { count: 1 });
});

test('fenced compare-and-set rejects stale owner and accepts current global fence', () => {
  const acquired = call('runner_lease_acquire', { owner: 'fenced-runner-a', lease_seconds: 180 });
  assert.equal(acquired.acquired, true, `runner_lease_acquire response: ${JSON.stringify(acquired)}`);
  const key = 'fenced-task-state';
  const stale = call('fenced_compare_and_set', {
    key, owner: 'fenced-runner-b', fencing_token: acquired.fencing_token,
    expected_revision: 0, new_value: { status: 'BAD' }
  });
  assert.equal(stale.success, false);
  assert.equal(stale.error, 'STALE_RUNNER_FENCE');
  const accepted = call('fenced_compare_and_set', {
    key, owner: 'fenced-runner-a', fencing_token: acquired.fencing_token,
    expected_revision: 0, new_value: { status: 'GOOD' }
  });
  assert.equal(accepted.updated, true, `fenced_compare_and_set response: ${JSON.stringify(accepted)}`);
  const staleToken = call('fenced_compare_and_set', {
    key, owner: 'fenced-runner-a', fencing_token: acquired.fencing_token + 1,
    expected_revision: 1, new_value: { status: 'BAD-AGAIN' }
  });
  assert.equal(staleToken.success, false);
  assert.equal(staleToken.error, 'STALE_RUNNER_FENCE');
  assert.equal(call('runner_lease_release', {
    owner: 'fenced-runner-a', fencing_token: acquired.fencing_token
  }).released, true);
});

test('global fencing APIs reject boolean and coerced fencing tokens', () => {
  const invalidAcquire = call('runner_lease_acquire', {
    owner: 'boolean-token-acquire', fencing_token: true, lease_seconds: 180
  });
  assert.equal(invalidAcquire.success, false);
  assert.match(invalidAcquire.error, /fencing_token must be a positive integer/);

  const acquired = call('runner_lease_acquire', {
    owner: 'strict-token-runner', lease_seconds: 180
  });
  assert.equal(acquired.acquired, true, `runner_lease_acquire response: ${JSON.stringify(acquired)}`);

  for (const invalidToken of [true, false, '1', 1.5, null]) {
    const rejectedCheck = call('runner_lease_check', {
      owner: 'strict-token-runner', fencing_token: invalidToken
    });
    assert.equal(rejectedCheck.success, false);
    assert.match(rejectedCheck.error, /fencing_token must be a positive integer/);

    const rejectedRelease = call('runner_lease_release', {
      owner: 'strict-token-runner', fencing_token: invalidToken
    });
    assert.equal(rejectedRelease.success, false);
    assert.match(rejectedRelease.error, /fencing_token must be a positive integer/);
  }

  const rejectedFencedWrite = call('fenced_compare_and_set', {
    key: 'boolean-fence-key', owner: 'strict-token-runner',
    fencing_token: true, expected_revision: 0, new_value: { unsafe: true }
  });
  assert.equal(rejectedFencedWrite.success, false);
  assert.match(rejectedFencedWrite.error, /fencing_token must be a positive integer/);

  assert.equal(call('runner_lease_release', {
    owner: 'strict-token-runner', fencing_token: acquired.fencing_token
  }).released, true);
});

test('monitoring upserts require the current global runner fence', () => {
  const acquired = call('runner_lease_acquire', { owner: 'monitor-runner-a', lease_seconds: 180 });
  assert.equal(acquired.acquired, true);
  const record = { source: 'reddit', source_id: 'monitor-1', title: 'Safe write' };
  const missingFence = call('monitor_upsert', { record });
  assert.equal(missingFence.success, false);
  assert.match(missingFence.error, /owner must be a non-empty string/);
  const staleFence = call('monitor_upsert', {
    record, owner: 'monitor-runner-b', fencing_token: acquired.fencing_token
  });
  assert.equal(staleFence.success, false);
  assert.equal(staleFence.error, 'STALE_RUNNER_FENCE');
  const wrongToken = call('monitor_analysis_upsert', {
    record, owner: 'monitor-runner-a', fencing_token: acquired.fencing_token + 1
  });
  assert.equal(wrongToken.success, false);
  assert.equal(wrongToken.error, 'STALE_RUNNER_FENCE');
  const accepted = call('monitor_upsert', {
    record, owner: 'monitor-runner-a', fencing_token: acquired.fencing_token
  });
  assert.equal(accepted.success, true);
  assert.equal(accepted.inserted, true);
  assert.equal(call('runner_lease_release', {
    owner: 'monitor-runner-a', fencing_token: acquired.fencing_token
  }).released, true);
});

test('monitoring upsert durably stores records and deduplicates by source plus source_id', () => {
  const acquired = call('runner_lease_acquire', { owner: 'monitor-persist-runner', lease_seconds: 180 });
  assert.equal(acquired.acquired, true);
  const fence = {
    owner: 'monitor-persist-runner',
    fencing_token: acquired.fencing_token
  };
  const firstRecord = {
    source: 'Reddit',
    source_id: 'post-123',
    title: 'Original title',
    content: 'Original body'
  };
  const sheetBefore = spreadsheet.getSheetByName('MonitoredItems');
  const rowsBefore = sheetBefore ? sheetBefore.getLastRow() : 0;
  const first = call('monitor_upsert', { ...fence, record: firstRecord });
  assert.equal(first.success, true);
  assert.equal(first.inserted, true);
  assert.equal(first.sheet, 'MonitoredItems');

  const updatedRecord = { ...firstRecord, title: 'Updated title' };
  const second = call('monitor_upsert', { ...fence, record: updatedRecord });
  assert.equal(second.success, true);
  assert.equal(second.inserted, false);
  assert.equal(second.record_key, 'reddit:post-123');

  const sheet = spreadsheet.getSheetByName('MonitoredItems');
  assert.ok(sheet);
  const redditRow = sheet.data.find(row => row[0] === 'reddit:post-123');
  assert.ok(redditRow, 'persisted Reddit row must be present');
  assert.equal(redditRow[1], 'reddit');
  assert.equal(redditRow[2], 'post-123');
  assert.deepEqual(JSON.parse(redditRow[3]), updatedRecord);

  assert.equal(sheet.getLastRow(), rowsBefore + 1, 'duplicate source record must not append a second row');

  const sameIdDifferentSource = call('monitor_upsert', {
    ...fence,
    record: { source: 'hackernews', source_id: 'post-123', title: 'Separate source' }
  });
  assert.equal(sameIdDifferentSource.success, true);
  assert.equal(sameIdDifferentSource.inserted, true);
  assert.equal(sheet.getLastRow(), rowsBefore + 2, 'different sources may legitimately reuse a source_id');

  assert.equal(call('runner_lease_release', fence).released, true);
});

test('monitoring upserts namespace IDs by site or instance and migrate legacy keys', () => {
  const acquired = call('runner_lease_acquire', { owner: 'monitor-namespace-runner', lease_seconds: 180 });
  assert.equal(acquired.acquired, true);
  const fence = {
    owner: 'monitor-namespace-runner',
    fencing_token: acquired.fencing_token
  };

  const legacy = call('monitor_upsert', {
    ...fence,
    record: { source: 'stack_exchange', source_id: '42', title: 'Legacy row' }
  });
  assert.equal(legacy.inserted, true);

  const migrated = call('monitor_upsert', {
    ...fence,
    record: {
      source: 'stack_exchange', source_id: '42',
      source_group: 'stackoverflow', title: 'Migrated row'
    }
  });
  assert.equal(migrated.success, true);
  assert.equal(migrated.inserted, false);
  assert.equal(migrated.record_key, 'stack_exchange:stackoverflow:42');

  const otherSite = call('monitor_upsert', {
    ...fence,
    record: {
      source: 'stack_exchange', source_id: '42',
      source_group: 'superuser', title: 'Other site'
    }
  });
  assert.equal(otherSite.inserted, true);
  assert.equal(otherSite.record_key, 'stack_exchange:superuser:42');

  const repeat = call('monitor_upsert', {
    ...fence,
    record: {
      source: 'stack_exchange', source_id: '42',
      source_group: 'stackoverflow', title: 'Updated migrated row'
    }
  });
  assert.equal(repeat.inserted, false);

  const sheet = spreadsheet.getSheetByName('MonitoredItems');
  assert.ok(sheet.data.some(row => row[0] === 'stack_exchange:stackoverflow:42'));
  assert.ok(sheet.data.some(row => row[0] === 'stack_exchange:superuser:42'));
  assert.ok(!sheet.data.some(row => row[0] === 'stack_exchange:42'));

  assert.equal(call('runner_lease_release', fence).released, true);
});

test('compare-and-set write requires valid API token', () => {
  const denied = call('compare_and_set', { key: 'secure', expected_revision: 0, new_value: { x: 1 } }, 'bad-token');
  assert.equal(denied.success, false);
  assert.equal(denied.error, 'UNAUTHORIZED');
  assert.equal(call('get_versioned', { key: 'secure' }).found, false);
});

test('compare-and-set advances revision for each successful write', () => {
  assert.equal(call('compare_and_set', { key: 'revision-key', expected_revision: 0, new_value: 1 }).revision, 1);
  assert.equal(call('compare_and_set', { key: 'revision-key', expected_revision: 1, new_value: 2 }).revision, 2);
});

test('delete preserves the CAS revision and stale writers cannot recreate a deleted key', () => {
  assert.equal(call('compare_and_set', { key: 'aba-key', expected_revision: 0, new_value: { count: 1 } }).revision, 1);
  const staleSnapshot = call('get_versioned', { key: 'aba-key' });
  assert.equal(staleSnapshot.revision, 1);
  assert.equal(call('delete', { key: 'aba-key' }).deleted, true);
  const afterDelete = call('get_versioned', { key: 'aba-key' });
  assert.equal(afterDelete.found, false);
  assert.equal(afterDelete.revision, 2);
  const staleWrite = call('compare_and_set', { key: 'aba-key', expected_revision: staleSnapshot.revision, new_value: { count: 99 } });
  assert.equal(staleWrite.updated, false);
  assert.equal(staleWrite.conflict, true);
  assert.equal(call('get', { key: 'aba-key' }).found, false);
  const recreated = call('compare_and_set', { key: 'aba-key', expected_revision: 2, new_value: { count: 3 } });
  assert.equal(recreated.updated, true);
  assert.equal(recreated.revision, 3);
  assert.deepEqual(JSON.parse(JSON.stringify(call('get', { key: 'aba-key' }).value)), { count: 3 });
});


test('persists sanitized Apps Script exceptions to the append-only diagnostics sheet', () => {
  const existingSheet = spreadsheet.getSheetByName('UWP_ERROR_DIAGNOSTICS');
  const rowsBefore = existingSheet ? existingSheet.getLastRow() : 0;
  const first = call('get', { key: null });
  assert.equal(first.success, false);
  assert.match(first.error, /key must be a non-empty string/);

  const sheet = spreadsheet.getSheetByName('UWP_ERROR_DIAGNOSTICS');
  assert.ok(sheet, 'diagnostics sheet must be created on first server-side exception');
  assert.deepEqual(sheet.data[0], [
    'timestamp', 'request_id', 'action', 'error_type',
    'error', 'stack', 'lock_wait_ms', 'total_ms'
  ]);
  assert.equal(sheet.getLastRow(), rowsBefore + 1);
  const firstRow = sheet.data[rowsBefore];
  assert.equal(firstRow[2], 'get');
  assert.equal(firstRow[3], 'Error');
  assert.match(firstRow[4], /key must be a non-empty string/);
  assert.ok(String(firstRow[1]).length > 0, 'request correlation ID must be stored');
  assert.ok(String(firstRow[5]).length > 0, 'server stack must be stored');
  assert.equal(JSON.stringify(firstRow).includes('test-secret'), false);

  const second = call('get', { key: undefined });
  assert.equal(second.success, false);
  assert.equal(sheet.getLastRow(), rowsBefore + 2, 'each failure appends one new diagnostics row');
  assert.notEqual(sheet.data[rowsBefore][1], sheet.data[rowsBefore + 1][1], 'each request must have a distinct request ID');
});

test('diagnostic field helpers handle nulls and bound oversized values', () => {
  assert.equal(context.diagnosticText_(null, 10), '');
  assert.equal(context.diagnosticText_(undefined, 10), '');
  assert.equal(context.diagnosticText_('x'.repeat(30), 10).length, 10);
  assert.equal(context.diagnosticNumber_(null), '');
  assert.equal(context.diagnosticNumber_('not-a-number'), '');
  assert.equal(context.diagnosticNumber_('12'), 12);
});

test('returns retryable LOCK_BUSY when the 15-second project lock cannot be acquired', () => {
  const releasesBefore = lockStats.releases;
  lockStats.acquire = false;
  try {
    const result = call('ping');
    assert.deepEqual(result, { success: false, error: 'LOCK_BUSY', retryable: true });
    assert.equal(lockStats.releases, releasesBefore, 'a lock not acquired must not be released');
  } finally {
    lockStats.acquire = true;
  }
});

test('string fields reject null, undefined, numbers and blank strings', () => {
  for (const key of [null, 123, '', '   ']) {
    const result = call('get', { key });
    assert.equal(result.success, false);
    assert.match(result.error, /key must be a non-empty string/);
  }
  const missing = call('get', {});
  assert.equal(missing.success, false);
  assert.match(missing.error, /key must be a non-empty string/);

  const acquired = call('runner_lease_acquire', { owner: 'strict-string-owner' });
  assert.equal(acquired.acquired, true);
  const invalidOwner = call('runner_lease_check', {
    owner: 123, fencing_token: acquired.fencing_token
  });
  assert.equal(invalidOwner.success, false);
  assert.match(invalidOwner.error, /owner must be a non-empty string/);
  assert.equal(call('runner_lease_release', {
    owner: 'strict-string-owner', fencing_token: acquired.fencing_token
  }).released, true);
});

test('diagnostic text neutralizes spreadsheet formula prefixes', () => {
  for (const prefix of ['=', '+', '-', '@']) {
    assert.equal(context.diagnosticText_(prefix + '1+1', 20), "'" + prefix + '1+1');
  }
});

test('lease duration rejects null, strings, booleans, fractions and out-of-range values', () => {
  const invalidDurations = [null, '180', '', true, false, 0, 29, 86401, 30.5];
  for (const lease_seconds of invalidDurations) {
    const taskLease = call('lease_start', {
      task_id: 'invalid-duration-task', owner: 'duration-runner', lease_seconds
    });
    assert.equal(taskLease.success, false);
    assert.match(taskLease.error, /lease_seconds must be an integer between 30 and 86400/);

    const runnerLease = call('runner_lease_acquire', {
      owner: 'invalid-duration-runner', lease_seconds
    });
    assert.equal(runnerLease.success, false);
    assert.match(runnerLease.error, /lease_seconds must be an integer between 30 and 86400/);
  }

  assert.equal(call('lease_start', {
    task_id: 'valid-duration-task', owner: 'duration-runner', lease_seconds: 30
  }).valid, true);
  const defaultLease = call('runner_lease_acquire', { owner: 'default-duration-runner' });
  assert.equal(defaultLease.acquired, true);
  assert.equal(defaultLease.expires_at - Date.now() <= 180000, true);
  assert.equal(call('runner_lease_release', {
    owner: 'default-duration-runner', fencing_token: defaultLease.fencing_token
  }).released, true);
});


test('corrupt persisted revisions and lease numbers are rejected instead of coerced', () => {
  call('set', { key: 'corrupt-revision-key', value: { ok: true } });
  const persistence = context.getTestSheet('Persistence');
  const revisionRow = persistence.data.findIndex((row, index) => index > 0 && row[0] === 'corrupt-revision-key');
  assert.ok(revisionRow > 0);
  persistence.data[revisionRow][3] = 'not-a-number';
  const badRevision = call('compare_and_set', {
    key: 'corrupt-revision-key', expected_revision: 1, new_value: { bad: true }
  });
  assert.equal(badRevision.success, false);
  assert.match(badRevision.error, /revision in storage must be a non-negative integer/);

  const acquired = call('runner_lease_acquire', { owner: 'corrupt-storage-runner', lease_seconds: 180 });
  assert.equal(acquired.acquired, true);
  const leaseSheet = context.getTestSheet('RunnerLease');
  leaseSheet.data[1][2] = 'NaN';
  const badExpiry = call('runner_lease_check', {
    owner: 'corrupt-storage-runner', fencing_token: acquired.fencing_token
  });
  assert.equal(badExpiry.success, false);
  assert.match(badExpiry.error, /runner lease expiry in storage must be a non-negative integer/);
  leaseSheet.data[1][2] = acquired.expires_at;
  leaseSheet.data[1][3] = '1';
  const badFence = call('runner_lease_check', {
    owner: 'corrupt-storage-runner', fencing_token: acquired.fencing_token
  });
  assert.equal(badFence.success, false);
  assert.match(badFence.error, /stored fencing token in storage must be a non-negative integer/);
  leaseSheet.data[1][3] = acquired.fencing_token;
  assert.equal(call('runner_lease_release', {
    owner: 'corrupt-storage-runner', fencing_token: acquired.fencing_token
  }).released, true);
});

test('compare-and-set revision rejects null, strings, booleans and fractions', () => {
  for (const expected_revision of [null, '0', '', true, false, 0.5, -1]) {
    const plain = call('compare_and_set', {
      key: 'strict-revision-' + String(expected_revision),
      expected_revision, new_value: { invalid: true }
    });
    assert.equal(plain.success, false);
    assert.match(plain.error, /expected_revision must be a non-negative integer/);
  }

  const acquired = call('runner_lease_acquire', {
    owner: 'strict-revision-fence-runner', lease_seconds: 180
  });
  assert.equal(acquired.acquired, true);
  const fenced = call('fenced_compare_and_set', {
    key: 'strict-fenced-revision', owner: 'strict-revision-fence-runner',
    fencing_token: acquired.fencing_token, expected_revision: null,
    new_value: { invalid: true }
  });
  assert.equal(fenced.success, false);
  assert.match(fenced.error, /expected_revision must be a non-negative integer/);
  assert.equal(call('runner_lease_release', {
    owner: 'strict-revision-fence-runner', fencing_token: acquired.fencing_token
  }).released, true);

  assert.equal(call('compare_and_set', {
    key: 'strict-revision-valid', expected_revision: 0, new_value: { valid: true }
  }).updated, true);
});
