/**
 * Unified Workflow Platform - Google Sheets persistence API.
 * Configure Script Properties:
 *   UWP_SPREADSHEET_ID = target Google Spreadsheet ID
 *   UWP_API_TOKEN      = long random secret shared with GitHub Actions
 * Deploy as a Web App, execute as the deploying account, access: Anyone.
 * The API itself authenticates every POST using UWP_API_TOKEN.
 */
function doPost(e) {
  var lock = LockService.getScriptLock();
  var ss = null;
  var requestStartedAt = Date.now();
  var lockWaitMs = null;
  var action = 'unknown';
  var requestId = 'unavailable';
  try {
    var body = JSON.parse((e && e.postData && e.postData.contents) || '{}');
    requestId = (typeof body.request_id === 'string' && body.request_id.trim())
      ? body.request_id.trim().slice(0, 80) : createRequestId_();
    var props = PropertiesService.getScriptProperties();
    var expectedToken = props.getProperty('UWP_API_TOKEN');
    action = (typeof body.action === 'string' && body.action.trim()) ? body.action.trim() : 'unknown';
    if (!expectedToken || !constantTimeEquals_(String(body.token || ''), expectedToken)) {
      return json_({ success: false, error: 'UNAUTHORIZED' });
    }

    if (!lock.tryLock(15000)) return json_({ success: false, error: 'LOCK_BUSY', retryable: true });
    lockWaitMs = Date.now() - requestStartedAt;
    var dispatchStartedAt = Date.now();
    var spreadsheetId = props.getProperty('UWP_SPREADSHEET_ID');
    if (!spreadsheetId) throw new Error('UWP_SPREADSHEET_ID is not configured');
    ss = SpreadsheetApp.openById(spreadsheetId);
    var result = dispatch_(ss, body);
    result.request_id = requestId;
    console.log(JSON.stringify({event: 'uwp_api_request', request_id: requestId, action: action, lock_wait_ms: lockWaitMs, dispatch_ms: Date.now() - dispatchStartedAt, total_ms: Date.now() - requestStartedAt, success: !!result.success}));
    return json_(result);
  } catch (err) {
    var errorDetails = safeErrorDetails_(err);
    try {
      // Persist only while this request owns the project lock. If lock acquisition
      // failed, skip the sheet write rather than racing another request.
      if (lock && lock.hasLock()) {
        if (!ss) {
          var diagnosticSpreadsheetId = PropertiesService.getScriptProperties().getProperty('UWP_SPREADSHEET_ID');
          if (diagnosticSpreadsheetId) ss = SpreadsheetApp.openById(diagnosticSpreadsheetId);
        }
        if (ss) appendErrorDiagnostic_(ss, {
          timestamp: new Date().toISOString(),
          request_id: requestId,
          action: action,
          error_type: errorDetails.error_type,
          error: errorDetails.message,
          stack: errorDetails.stack,
          lock_wait_ms: lockWaitMs,
          total_ms: Date.now() - requestStartedAt
        });
      }
    } catch (diagnosticError) {
      console.log(JSON.stringify({
        event: 'uwp_api_error_diagnostic_persist_failed',
        request_id: requestId,
        error: safeError_(diagnosticError)
      }));
    }
    console.log(JSON.stringify({event: 'uwp_api_request_failed', request_id: requestId, action: action, lock_wait_ms: lockWaitMs, total_ms: Date.now() - requestStartedAt, error_type: errorDetails.error_type, error: errorDetails.message, stack: errorDetails.stack}));
    return json_({ success: false, request_id: requestId, error: errorDetails.message, error_type: errorDetails.error_type, stack: errorDetails.stack });
  } finally {
    try { if (lock.hasLock()) lock.releaseLock(); } catch (ignored) {}
  }
}

function appendErrorDiagnostic_(ss, details) {
  var headers = [
    'timestamp', 'request_id', 'action', 'error_type',
    'error', 'stack', 'lock_wait_ms', 'total_ms'
  ];
  var sheet = ensureSheet_(ss, 'UWP_ERROR_DIAGNOSTICS', headers);
  var row = Math.max(sheet.getLastRow() + 1, 2);
  sheet.getRange(row, 1, 1, headers.length).setValues([[
    diagnosticText_(details.timestamp, 40),
    diagnosticText_(details.request_id, 80),
    diagnosticText_(details.action, 100),
    diagnosticText_(details.error_type, 80),
    diagnosticText_(details.error, 500),
    diagnosticText_(details.stack, 1800),
    diagnosticNumber_(details.lock_wait_ms),
    diagnosticNumber_(details.total_ms)
  ]]);
  return { success: true, row: row };
}

function diagnosticText_(value, maxLength) {
  if (value === null || value === undefined) return '';
  var text = String(value).slice(0, maxLength);
  // Prevent untrusted diagnostics from being interpreted as spreadsheet formulas.
  return ['=', '+', '-', '@'].indexOf(text.charAt(0)) !== -1 ? "'" + text : text;
}

function diagnosticNumber_(value) {
  if (value === null || value === undefined || value === '') return '';
  var number = Number(value);
  return isFinite(number) ? number : '';
}

function dispatch_(ss, body) {
  // Action names are API identifiers; reject non-strings instead of coercing them.
  var action = typeof body.action === 'string' ? body.action.trim() : '';
  if (action === 'ping') return { success: true, status: 'CONNECTED' };
  if (action === 'get') return getValue_(ss, body.key);
  if (action === 'get_versioned') return getVersionedValue_(ss, body.key);
  if (action === 'compare_and_set') return compareAndSetValue_(ss, body);
  if (action === 'fenced_compare_and_set') return fencedCompareAndSetValue_(ss, body);
  if (action === 'set') return setValue_(ss, body.key, body.value);
  if (action === 'delete') return deleteValue_(ss, body.key);
  if (action === 'lease_start') return leaseStart_(ss, body);
  if (action === 'lease_heartbeat') return leaseHeartbeat_(ss, body);
  if (action === 'lease_check') return leaseCheck_(ss, body);
  if (action === 'lease_inspect') return leaseInspect_(ss, body);
  if (action === 'lease_release') return leaseRelease_(ss, body);
  if (action === 'runner_lease_acquire') return runnerLeaseAcquire_(ss, body);
  if (action === 'runner_lease_heartbeat') return runnerLeaseHeartbeat_(ss, body);
  if (action === 'runner_lease_check') return runnerLeaseCheck_(ss, body);
  if (action === 'runner_lease_release') return runnerLeaseRelease_(ss, body);
  if (action === 'monitor_upsert') return monitorUpsert_(ss, body);
  if (action === 'monitor_analysis_upsert') return monitorAnalysisUpsert_(ss, body);
  return { success: false, error: 'UNKNOWN_ACTION' };
}

function getValue_(ss, key) {
  requireString_(key, 'key');
  var sheet = ensureSheet_(ss, 'Persistence', ['key', 'value_json', 'updated_at', 'revision', 'deleted']);
  var row = findRow_(sheet, 1, String(key));
  if (!row || sheet.getRange(row, 5).getValue() === true) return { success: true, found: false, value: null };
  var raw = sheet.getRange(row, 2).getValue();
  return { success: true, found: true, value: JSON.parse(String(raw)) };
}

function getVersionedValue_(ss, key) {
  requireString_(key, 'key');
  var sheet = ensureSheet_(ss, 'Persistence', ['key', 'value_json', 'updated_at', 'revision', 'deleted']);
  var row = findRow_(sheet, 1, String(key));
  if (!row) return { success: true, found: false, value: null, revision: 0 };
  var values = sheet.getRange(row, 2, 1, 4).getValues()[0];
  var deleted = values[3] === true;
  return { success: true, found: !deleted, value: deleted ? null : JSON.parse(String(values[0])), revision: storedNonNegativeInteger_(values[2], 'revision', 0) };
}

function storedNonNegativeInteger_(value, name, defaultValue) {
  // Blank cells are valid only as an uninitialized value; populated cells
  // must contain an actual finite, non-negative integer number.
  if (value === '' || value === null || value === undefined) return defaultValue;
  if (typeof value !== 'number' || !isFinite(value) ||
      value < 0 || Math.floor(value) !== value) {
    throw new Error(name + ' in storage must be a non-negative integer');
  }
  return value;
}

function expectedRevision_(value) {
  if (typeof value !== 'number' || !isFinite(value) ||
      value < 0 || Math.floor(value) !== value) {
    throw new Error('expected_revision must be a non-negative integer');
  }
  return value;
}

function compareAndSetValue_(ss, body) {
  requireString_(body.key, 'key');
  if (body.expected_revision === undefined || body.new_value === undefined) throw new Error('expected_revision and new_value are required');
  var expected = expectedRevision_(body.expected_revision);
  var sheet = ensureSheet_(ss, 'Persistence', ['key', 'value_json', 'updated_at', 'revision', 'deleted']);
  var key = String(body.key);
  var row = findRow_(sheet, 1, key);
  var currentRevision = row ? storedNonNegativeInteger_(sheet.getRange(row, 4).getValue(), 'revision', 0) : 0;
  if (currentRevision !== expected) return { success: true, updated: false, conflict: true, revision: currentRevision };
  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  var nextRevision = currentRevision + 1;
  sheet.getRange(row, 1, 1, 5).setValues([[key, JSON.stringify(body.new_value), new Date().toISOString(), nextRevision, false]]);
  return { success: true, updated: true, revision: nextRevision };
}

function fencedCompareAndSetValue_(ss, body) {
  requireString_(body.key, 'key');
  requireString_(body.owner, 'owner');
  var token = body.fencing_token;
  if (typeof token !== 'number' || !isFinite(token) || token < 1 || Math.floor(token) !== token) throw new Error('fencing_token must be a positive integer');
  if (body.expected_revision === undefined || body.new_value === undefined) throw new Error('expected_revision and new_value are required');

  // doPost holds the project-wide ScriptLock for this entire dispatch.
  // Check the current global lease and perform the CAS write under that same lock.
  var leaseSheet = runnerLeaseSheet_(ss);
  var leaseRow = findRow_(leaseSheet, 1, 'platform');
  if (!leaseRow) return { success: false, error: 'RUNNER_LEASE_NOT_FOUND' };
  var lease = leaseSheet.getRange(leaseRow, 2, 1, 3).getValues()[0];
  if (String(lease[0]) !== String(body.owner) || storedNonNegativeInteger_(lease[2], 'stored fencing token', 0) !== token) {
    return { success: false, error: 'STALE_RUNNER_FENCE' };
  }
  if (storedNonNegativeInteger_(lease[1], 'runner lease expiry', 0) <= Date.now()) return { success: false, error: 'RUNNER_LEASE_EXPIRED' };

  var expected = expectedRevision_(body.expected_revision);
  var sheet = ensureSheet_(ss, 'Persistence', ['key', 'value_json', 'updated_at', 'revision', 'deleted']);
  var key = String(body.key);
  var row = findRow_(sheet, 1, key);
  var currentRevision = row ? storedNonNegativeInteger_(sheet.getRange(row, 4).getValue(), 'revision', 0) : 0;
  if (currentRevision !== expected) return { success: true, updated: false, conflict: true, revision: currentRevision };
  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  var nextRevision = currentRevision + 1;
  sheet.getRange(row, 1, 1, 5).setValues([[key, JSON.stringify(body.new_value), new Date().toISOString(), nextRevision, false]]);
  return { success: true, updated: true, revision: nextRevision, fencing_token: token };
}

function setValue_(ss, key, value) {
  requireString_(key, 'key');
  if (value === undefined) throw new Error('value is required');
  var sheet = ensureSheet_(ss, 'Persistence', ['key', 'value_json', 'updated_at', 'revision', 'deleted']);
  var row = findRow_(sheet, 1, String(key));
  var revision = row ? storedNonNegativeInteger_(sheet.getRange(row, 4).getValue(), 'revision', 0) + 1 : 1;
  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  sheet.getRange(row, 1, 1, 5).setValues([[
    String(key), JSON.stringify(value), new Date().toISOString(), revision, false
  ]]);
  return { success: true, action: 'SET', key: String(key), revision: revision };
}

function deleteValue_(ss, key) {
  requireString_(key, 'key');
  var sheet = ensureSheet_(ss, 'Persistence', ['key', 'value_json', 'updated_at', 'revision', 'deleted']);
  var row = findRow_(sheet, 1, String(key));
  var wasPresent = !!row && sheet.getRange(row, 5).getValue() !== true;
  if (wasPresent) {
    var revision = storedNonNegativeInteger_(sheet.getRange(row, 4).getValue(), 'revision', 0) + 1;
    sheet.getRange(row, 2, 1, 4).setValues([[null, new Date().toISOString(), revision, true]]);
  }
  return { success: true, action: 'DELETE', key: String(key), deleted: wasPresent };
}

function leaseStart_(ss, body) {
  var p = leaseParams_(body);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, p.taskId);
  var now = Date.now();
  if (row) {
    var existing = sheet.getRange(row, 2, 1, 2).getValues()[0];
    var existingOwner = String(existing[0]);
    var expiresAt = storedNonNegativeInteger_(existing[1], 'lease expiry', 0);
    if (expiresAt > now && existingOwner !== p.owner) {
      return { success: false, error: 'LEASE_ALREADY_HELD', owner: existingOwner, expires_at: expiresAt };
    }
  } else {
    row = Math.max(sheet.getLastRow() + 1, 2);
  }
  var expiry = now + p.seconds * 1000;
  sheet.getRange(row, 1, 1, 4).setValues([[p.taskId, p.owner, expiry, new Date(now).toISOString()]]);
  return { success: true, valid: true, task_id: p.taskId, owner: p.owner, expires_at: expiry };
}

function leaseHeartbeat_(ss, body) {
  var p = leaseParams_(body);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, p.taskId);
  if (!row) return { success: false, error: 'LEASE_NOT_FOUND' };
  var values = sheet.getRange(row, 2, 1, 2).getValues()[0];
  if (String(values[0]) !== p.owner) return { success: false, error: 'LEASE_OWNER_MISMATCH' };
  if (storedNonNegativeInteger_(values[1], 'lease expiry', 0) <= Date.now()) return { success: false, error: 'LEASE_EXPIRED' };
  var now = Date.now();
  var expiry = now + p.seconds * 1000;
  sheet.getRange(row, 3, 1, 2).setValues([[expiry, new Date(now).toISOString()]]);
  return { success: true, valid: true, expires_at: expiry };
}

function leaseCheck_(ss, body) {
  var p = leaseParams_(body);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, p.taskId);
  if (!row) return { success: true, valid: false, error: 'LEASE_NOT_FOUND' };
  var values = sheet.getRange(row, 2, 1, 2).getValues()[0];
  var expiresAt = storedNonNegativeInteger_(values[1], 'lease expiry', 0);
  var valid = String(values[0]) === p.owner && expiresAt > Date.now();
  return { success: true, valid: valid, expires_at: expiresAt };
}

function leaseInspect_(ss, body) {
  requireString_(body.task_id, 'task_id');
  var taskId = String(body.task_id);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, taskId);
  if (!row) return { success: true, active: false, owner: null, expires_at: null };

  var values = sheet.getRange(row, 2, 1, 2).getValues()[0];
  var owner = String(values[0]);
  var expiresAt = storedNonNegativeInteger_(values[1], 'lease expiry', 0);
  var active = expiresAt > Date.now();
  return {
    success: true,
    active: active,
    owner: active ? owner : null,
    expires_at: expiresAt
  };
}

function leaseRelease_(ss, body) {
  var p = leaseParams_(body);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, p.taskId);
  if (!row) return { success: true, released: false, error: 'LEASE_NOT_FOUND' };
  var owner = String(sheet.getRange(row, 2).getValue());
  if (owner !== p.owner) return { success: false, error: 'LEASE_OWNER_MISMATCH' };
  sheet.deleteRow(row);
  return { success: true, released: true };
}

function leaseSeconds_(body) {
  if (!Object.prototype.hasOwnProperty.call(body, 'lease_seconds') || body.lease_seconds === undefined) return 180;
  var seconds = body.lease_seconds;
  if (typeof seconds !== 'number' || !isFinite(seconds) ||
      Math.floor(seconds) !== seconds || seconds < 30 || seconds > 86400) {
    throw new Error('lease_seconds must be an integer between 30 and 86400');
  }
  return seconds;
}

function runnerLeaseParams_(body, requireFencingToken) {
  requireString_(body.owner, 'owner');
  var seconds = leaseSeconds_(body);
  var hasToken = body.fencing_token !== undefined;
  var token = body.fencing_token;
  if ((requireFencingToken && !hasToken) ||
      (hasToken && (typeof token !== 'number' || !isFinite(token) || token < 1 || Math.floor(token) !== token))) {
    throw new Error('fencing_token must be a positive integer');
  }
  return { owner: String(body.owner), seconds: Math.floor(seconds), fencingToken: hasToken ? token : null };
}

function runnerLeaseSheet_(ss) {
  return ensureSheet_(ss, 'RunnerLease', ['lease_key', 'owner', 'expires_at_ms', 'fencing_token', 'updated_at']);
}

function runnerLeaseAcquire_(ss, body) {
  var p = runnerLeaseParams_(body, false);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');
  var now = Date.now();
  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  var owner = String(values[0] || '');
  var expires = storedNonNegativeInteger_(values[1], 'runner lease expiry', 0);
  var fencing = storedNonNegativeInteger_(values[2], 'stored fencing token', 0);
  if (expires > now && owner && owner !== p.owner) {
    return { success: true, acquired: false, error: 'RUNNER_LEASE_ALREADY_HELD', expires_at: expires };
  }
  if (expires > now && owner === p.owner) {
    return { success: true, acquired: true, owner: owner, fencing_token: fencing, expires_at: expires };
  }
  fencing += 1;
  var expiry = now + p.seconds * 1000;
  sheet.getRange(row, 1, 1, 5).setValues([['platform', p.owner, expiry, fencing, new Date(now).toISOString()]]);
  return { success: true, acquired: true, owner: p.owner, fencing_token: fencing, expires_at: expiry };
}

function runnerLeaseHeartbeat_(ss, body) {
  var p = runnerLeaseParams_(body, true);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');
  if (!row) return { success: true, valid: false, error: 'RUNNER_LEASE_NOT_FOUND' };
  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  if (String(values[0]) !== p.owner || storedNonNegativeInteger_(values[2], 'stored fencing token', 0) !== p.fencingToken) return { success: true, valid: false, error: 'RUNNER_LEASE_OWNER_OR_FENCE_MISMATCH' };
  if (storedNonNegativeInteger_(values[1], 'runner lease expiry', 0) <= Date.now()) return { success: true, valid: false, error: 'RUNNER_LEASE_EXPIRED' };
  var now = Date.now(), expiry = now + p.seconds * 1000;
  sheet.getRange(row, 3, 1, 2).setValues([[expiry, p.fencingToken]]);
  sheet.getRange(row, 5).setValue(new Date(now).toISOString());
  return { success: true, valid: true, expires_at: expiry, fencing_token: p.fencingToken };
}

function runnerLeaseCheck_(ss, body) {
  var p = runnerLeaseParams_(body, true);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');
  if (!row) return { success: true, valid: false, error: 'RUNNER_LEASE_NOT_FOUND' };
  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  var storedFence = storedNonNegativeInteger_(values[2], 'stored fencing token', 0);
  var storedExpiry = storedNonNegativeInteger_(values[1], 'runner lease expiry', 0);
  var valid = String(values[0]) === p.owner && storedFence === p.fencingToken && storedExpiry > Date.now();
  return { success: true, valid: valid, expires_at: storedExpiry };
}

function runnerLeaseRelease_(ss, body) {
  var p = runnerLeaseParams_(body, true);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');
  if (!row) return { success: true, released: false };
  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  if (String(values[0]) !== p.owner || storedNonNegativeInteger_(values[2], 'stored fencing token', 0) !== p.fencingToken) return { success: true, released: false, error: 'RUNNER_LEASE_OWNER_OR_FENCE_MISMATCH' };
  sheet.getRange(row, 2, 1, 2).setValues([['', 0]]);
  sheet.getRange(row, 5).setValue(new Date().toISOString());
  return { success: true, released: true };
}

function monitorUpsert_(ss, body) {
  return monitorRecordUpsert_(ss, body, 'MonitoredItems', 'source', 'source_id');
}

function monitorAnalysisUpsert_(ss, body) {
  return monitorRecordUpsert_(ss, body, 'AnalysisResults', 'source', 'source_id');
}

function monitorRecordUpsert_(ss, body, sheetName, sourceField, idField) {
  requireCurrentRunnerFence_(ss, body);
  var record = body.record;
  if (!record || typeof record !== 'object' || Array.isArray(record)) throw new Error('record must be an object');
  requireString_(record[sourceField], sourceField);
  requireString_(record[idField], idField);
  var source = String(record[sourceField]).trim().toLowerCase();
  var sourceId = String(record[idField]).trim();
  var namespace = '';
  if (typeof record.source_instance === 'string' && record.source_instance.trim()) {
    namespace = record.source_instance.trim().toLowerCase();
  } else if (typeof record.source_group === 'string' && record.source_group.trim()) {
    namespace = record.source_group.trim().toLowerCase();
  }
  var sheet = ensureSheet_(ss, sheetName, ['record_key', 'source', 'source_id', 'record_json', 'updated_at']);
  var key = namespace ? source + ':' + namespace + ':' + sourceId : source + ':' + sourceId;
  var row = findRow_(sheet, 1, key);
  // Migrate a legacy source:id row in place on its next namespaced update.
  if (!row && namespace) row = findRow_(sheet, 1, source + ':' + sourceId);
  var inserted = !row;
  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  sheet.getRange(row, 1, 1, 5).setValues([[key, source, sourceId, JSON.stringify(record), new Date().toISOString()]]);
  return { success: true, inserted: inserted, record_key: key, sheet: sheetName };
}

function requireCurrentRunnerFence_(ss, body) {
  requireString_(body.owner, 'owner');
  var token = body.fencing_token;
  if (typeof token !== 'number' || !isFinite(token) || token < 1 || Math.floor(token) !== token) {
    throw new Error('fencing_token must be a positive integer');
  }
  // The caller holds doPost's project-wide ScriptLock, so lease validation
  // and the monitoring-sheet write are atomic relative to lease transitions.
  var leaseSheet = runnerLeaseSheet_(ss);
  var leaseRow = findRow_(leaseSheet, 1, 'platform');
  if (!leaseRow) throw new Error('RUNNER_LEASE_NOT_FOUND');
  var lease = leaseSheet.getRange(leaseRow, 2, 1, 3).getValues()[0];
  if (String(lease[0]) !== String(body.owner) || storedNonNegativeInteger_(lease[2], 'stored fencing token', 0) !== token) {
    throw new Error('STALE_RUNNER_FENCE');
  }
  if (storedNonNegativeInteger_(lease[1], 'runner lease expiry', 0) <= Date.now()) throw new Error('RUNNER_LEASE_EXPIRED');
}

function leaseParams_(body) {
  requireString_(body.task_id, 'task_id');
  requireString_(body.owner, 'owner');
  var seconds = leaseSeconds_(body);
  return { taskId: String(body.task_id), owner: String(body.owner), seconds: Math.floor(seconds) };
}

function leaseSheet_(ss) {
  return ensureSheet_(ss, 'ExecutionLeases', ['task_id', 'owner', 'expires_at_ms', 'updated_at']);
}

function ensureSheet_(ss, name, headers) {
  var sheet = ss.getSheetByName(name) || ss.insertSheet(name);
  if (sheet.getLastRow() === 0) sheet.getRange(1, 1, 1, headers.length).setValues([headers]);
  else if (name === 'Persistence') {
    if (!sheet.getRange(1, 4).getValue()) sheet.getRange(1, 4).setValue('revision');
    if (!sheet.getRange(1, 5).getValue()) sheet.getRange(1, 5).setValue('deleted');
  }
  return sheet;
}

function findRow_(sheet, column, value) {
  var last = sheet.getLastRow();
  if (last < 2) return 0;
  var found = sheet.getRange(2, column, last - 1, 1)
    .createTextFinder(String(value)).matchEntireCell(true).findNext();
  return found ? found.getRow() : 0;
}

function requireString_(value, name) {
  // Do not coerce numbers, dates, null, or undefined into API identifier strings.
  if (typeof value !== 'string' || value.trim() === '') throw new Error(name + ' must be a non-empty string');
}

function constantTimeEquals_(a, b) {
  if (a.length !== b.length) return false;
  var diff = 0;
  for (var i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

function createRequestId_() {
  // Apps Script uses Utilities.getUuid(); the fallback also supports the
  // Node-based backend test harness where Apps Script services are absent.
  if (typeof Utilities !== 'undefined' && Utilities && typeof Utilities.getUuid === 'function') {
    return Utilities.getUuid();
  }
  return 'uwp-' + String(Date.now()) + '-' + String(Math.random()).slice(2);
}

function safeError_(err) {
  return String(err && err.message ? err.message : err).slice(0, 300);
}

function safeErrorDetails_(err) {
  var props = PropertiesService.getScriptProperties();
  var token = props.getProperty('UWP_API_TOKEN') || '';
  var spreadsheetId = props.getProperty('UWP_SPREADSHEET_ID') || '';
  var message = safeError_(err);
  var stack = String(err && err.stack ? err.stack : '').slice(0, 1800);
  [token, spreadsheetId].forEach(function(secret) {
    if (secret) {
      message = message.split(secret).join('[REDACTED]');
      stack = stack.split(secret).join('[REDACTED]');
    }
  });
  return {
    message: message,
    error_type: String(err && err.name ? err.name : 'Error').slice(0, 80),
    stack: stack || 'Stack trace unavailable'
  };
}

function json_(value) {
  return ContentService.createTextOutput(JSON.stringify(value))
    .setMimeType(ContentService.MimeType.JSON);
}
