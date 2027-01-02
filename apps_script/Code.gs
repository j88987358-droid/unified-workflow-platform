/**
 * Unified Workflow Platform - Google Sheets Persistence API
 * Hardened compatibility-preserving backend version.
 *
 * Script Properties:
 *   UWP_SPREADSHEET_ID = target Google Spreadsheet ID
 *   UWP_API_TOKEN      = long random secret shared with GitHub Actions
 *
 * Deployment:
 *   Execute as: Deploying account
 *   Access: Anyone
 *
 * Every POST request is authenticated using UWP_API_TOKEN.
 *
 * IMPORTANT:
 * - All POST actions are serialized with ScriptLock for atomic lease/CAS work.
 * - A busy lock returns LOCK_BUSY instead of waiting for 30 seconds.
 * - Legacy actions remain temporarily for compatibility with existing
 *   workflows and tests. Runner-owned writes must use fenced actions.
 * - Row lookup uses a bounded values scan instead of TextFinder, avoiding
 *   Apps Script TextFinder edge cases and keeping comparisons deterministic.
 */

var UWP_API_BUILD = 'uwp-fencing-owner-guard-2027-01-02-v6';
var UWP_LOCK_WAIT_MS = 15000;


/* =========================================================
   HTTP ENTRY POINTS
   ========================================================= */

function doGet(e) {
  return json_({
    success: true,
    status: 'CONNECTED',
    api_build: UWP_API_BUILD,
    probe: 'GET'
  });
}


function requestId_() {
  // Apps Script uses Utilities.getUuid(); Node-based CI mocks may omit Utilities.
  if (typeof Utilities !== 'undefined' && Utilities && typeof Utilities.getUuid === 'function') {
    return Utilities.getUuid();
  }
  return 'req-' + Date.now() + '-' + Math.random().toString(36).slice(2, 14);
}


function doPost(e) {
  var lock = null;
  var lockAcquired = false;
  var requestStartedAt = Date.now();
  var lockWaitMs = null;
  var action = 'unknown';
  var requestId = 'unavailable';

  try {
    requestId = requestId_();

    var rawBody = (e && e.postData && e.postData.contents) || '{}';
    var body = JSON.parse(rawBody);

    if (!body || typeof body !== 'object' || Array.isArray(body)) {
      throw new Error('Request body must be a JSON object');
    }

    if (typeof body.action !== 'string' || !body.action.trim()) {
      action = 'unknown';
    } else {
      action = body.action.trim();
    }

    var props = PropertiesService.getScriptProperties();
    var expectedToken = props.getProperty('UWP_API_TOKEN');

    if (
      !expectedToken ||
      !constantTimeEquals_(String(body.token || ''), String(expectedToken))
    ) {
      return json_({
        success: false,
        error: 'UNAUTHORIZED',
        request_id: requestId,
        api_build: UWP_API_BUILD
      });
    }

    // One script-wide lock protects lease acquisition, fencing checks and writes.
    lock = LockService.getScriptLock();
    var lockStartedAt = Date.now();
    lockAcquired = lock.tryLock(UWP_LOCK_WAIT_MS);
    lockWaitMs = Date.now() - lockStartedAt;

    if (!lockAcquired) {
      console.log(JSON.stringify({
        event: 'uwp_api_lock_busy',
        request_id: requestId,
        api_build: UWP_API_BUILD,
        action: action,
        lock_wait_ms: lockWaitMs,
        total_ms: Date.now() - requestStartedAt
      }));

      return json_({
        success: false,
        error: 'LOCK_BUSY',
        retryable: true
      });
    }

    var dispatchStartedAt = Date.now();
    var spreadsheetId = props.getProperty('UWP_SPREADSHEET_ID');

    if (!spreadsheetId) {
      throw new Error('UWP_SPREADSHEET_ID is not configured');
    }

    var ss = SpreadsheetApp.openById(spreadsheetId);
    var result = dispatch_(ss, body);

    if (!result || typeof result !== 'object' || Array.isArray(result)) {
      throw new Error('Action returned an invalid response');
    }

    console.log(JSON.stringify({
      event: 'uwp_api_request',
      request_id: requestId,
      api_build: UWP_API_BUILD,
      action: action,
      lock_wait_ms: lockWaitMs,
      dispatch_ms: Date.now() - dispatchStartedAt,
      total_ms: Date.now() - requestStartedAt,
      success: result.success === true
    }));

    result.request_id = requestId;
    result.api_build = UWP_API_BUILD;
    return json_(result);

  } catch (err) {
    var safeMessage = safeError_(err);
    try {
      // Only append to the diagnostics sheet while this request owns the
      // project lock; pre-lock parse failures stay in execution logs to avoid
      // concurrent append-row races.
      if (lockAcquired) {
        appendDiagnostic_(requestId, action, err, lockWaitMs, Date.now() - requestStartedAt);
      }
    } catch (diagnosticError) {
      console.log('UWP diagnostic write warning: ' + safeError_(diagnosticError));
    }

    console.log(JSON.stringify({
      event: 'uwp_api_request_failed',
      request_id: requestId,
      api_build: UWP_API_BUILD,
      action: action,
      lock_wait_ms: lockWaitMs,
      total_ms: Date.now() - requestStartedAt,
      error: safeMessage
    }));

    return json_({
      success: false,
      error: safeError_(err),
      request_id: requestId,
      api_build: UWP_API_BUILD
    });

  } finally {
    try {
      if (lock && lockAcquired && lock.hasLock()) {
        lock.releaseLock();
      }
    } catch (ignored) {
      console.log('UWP lock release warning: ' + safeError_(ignored));
    }
  }
}


/* =========================================================
   ACTION DISPATCHER
   ========================================================= */

function dispatch_(ss, body) {
  var action = (typeof body.action === 'string') ? body.action.trim() : '';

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


/* =========================================================
   PERSISTENCE
   ========================================================= */

function getValue_(ss, key) {
  requireString_(key, 'key');
  var sheet = ensureSheet_(ss, 'Persistence', [
    'key', 'value_json', 'updated_at', 'revision', 'deleted'
  ]);
  var row = findRow_(sheet, 1, String(key));

  if (!row || sheet.getRange(row, 5).getValue() === true) {
    return { success: true, found: false, value: null };
  }

  var raw = sheet.getRange(row, 2).getValue();
  return { success: true, found: true, value: JSON.parse(String(raw)) };
}


function getVersionedValue_(ss, key) {
  requireString_(key, 'key');
  var sheet = ensureSheet_(ss, 'Persistence', [
    'key', 'value_json', 'updated_at', 'revision', 'deleted'
  ]);
  var row = findRow_(sheet, 1, String(key));

  if (!row) {
    return { success: true, found: false, value: null, revision: 0 };
  }

  var values = sheet.getRange(row, 2, 1, 4).getValues()[0];
  var deleted = values[3] === true;

  return {
    success: true,
    found: !deleted,
    value: deleted ? null : JSON.parse(String(values[0])),
    revision: storedNonNegativeInteger_(values[2] === '' ? 0 : values[2], 'revision in storage')
  };
}


function compareAndSetValue_(ss, body) {
  requireString_(body.key, 'key');
  if (body.expected_revision === undefined || body.new_value === undefined) {
    throw new Error('expected_revision and new_value are required');
  }

  var expected = nonNegativeInteger_(body.expected_revision, 'expected_revision');
  var sheet = ensureSheet_(ss, 'Persistence', [
    'key', 'value_json', 'updated_at', 'revision', 'deleted'
  ]);
  var key = String(body.key);
  var row = findRow_(sheet, 1, key);
  var currentRevision = row
    ? storedNonNegativeInteger_(sheet.getRange(row, 4).getValue() === '' ? 0 : sheet.getRange(row, 4).getValue(), 'revision in storage')
    : 0;

  if (currentRevision !== expected) {
    return {
      success: true,
      updated: false,
      conflict: true,
      revision: currentRevision
    };
  }

  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  var nextRevision = currentRevision + 1;

  sheet.getRange(row, 1, 1, 5).setValues([[
    key,
    JSON.stringify(body.new_value),
    new Date().toISOString(),
    nextRevision,
    false
  ]]);

  return { success: true, updated: true, revision: nextRevision };
}


function fencedCompareAndSetValue_(ss, body) {
  requireString_(body.key, 'key');
  requireString_(body.owner, 'owner');
  var token = positiveInteger_(body.fencing_token, 'fencing_token');

  if (body.expected_revision === undefined || body.new_value === undefined) {
    throw new Error('expected_revision and new_value are required');
  }
  var expected = nonNegativeInteger_(body.expected_revision, 'expected_revision');

  // doPost holds ScriptLock across this check and the persistence write.
  requireCurrentRunnerFence_(ss, body);

  var sheet = ensureSheet_(ss, 'Persistence', [
    'key', 'value_json', 'updated_at', 'revision', 'deleted'
  ]);
  var key = String(body.key);
  var row = findRow_(sheet, 1, key);
  var currentRevision = row
    ? storedNonNegativeInteger_(sheet.getRange(row, 4).getValue() === '' ? 0 : sheet.getRange(row, 4).getValue(), 'revision in storage')
    : 0;

  if (currentRevision !== expected) {
    return {
      success: true,
      updated: false,
      conflict: true,
      revision: currentRevision
    };
  }

  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  var nextRevision = currentRevision + 1;

  sheet.getRange(row, 1, 1, 5).setValues([[
    key,
    JSON.stringify(body.new_value),
    new Date().toISOString(),
    nextRevision,
    false
  ]]);

  return {
    success: true,
    updated: true,
    revision: nextRevision,
    fencing_token: token
  };
}


function setValue_(ss, key, value) {
  requireString_(key, 'key');
  if (value === undefined) throw new Error('value is required');

  var sheet = ensureSheet_(ss, 'Persistence', [
    'key', 'value_json', 'updated_at', 'revision', 'deleted'
  ]);
  var row = findRow_(sheet, 1, String(key));
  var revision = row
    ? storedNonNegativeInteger_(sheet.getRange(row, 4).getValue() === '' ? 0 : sheet.getRange(row, 4).getValue(), 'revision in storage') + 1
    : 1;

  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);
  sheet.getRange(row, 1, 1, 5).setValues([[
    String(key), JSON.stringify(value), new Date().toISOString(), revision, false
  ]]);

  return {
    success: true,
    action: 'SET',
    key: String(key),
    revision: revision
  };
}


function deleteValue_(ss, key) {
  requireString_(key, 'key');
  var sheet = ensureSheet_(ss, 'Persistence', [
    'key', 'value_json', 'updated_at', 'revision', 'deleted'
  ]);
  var row = findRow_(sheet, 1, String(key));
  var wasPresent = !!row && sheet.getRange(row, 5).getValue() !== true;

  if (wasPresent) {
    var revision = storedNonNegativeInteger_(sheet.getRange(row, 4).getValue() === '' ? 0 : sheet.getRange(row, 4).getValue(), 'revision in storage') + 1;
    sheet.getRange(row, 2, 1, 4).setValues([[
      '', new Date().toISOString(), revision, true
    ]]);
  }

  return {
    success: true,
    action: 'DELETE',
    key: String(key),
    deleted: wasPresent
  };
}


/* =========================================================
   TASK EXECUTION LEASES
   ========================================================= */

function leaseStart_(ss, body) {
  var p = leaseParams_(body);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, p.taskId);
  var now = Date.now();

  if (row) {
    var existing = sheet.getRange(row, 2, 1, 2).getValues()[0];
    var existingOwner = String(existing[0] || '');
    var expiresAt = existing[1] === '' ? 0 : storedNonNegativeInteger_(existing[1], 'task lease expiry in storage');

    if (expiresAt > now && existingOwner !== p.owner) {
      return {
        success: false,
        error: 'LEASE_ALREADY_HELD',
        owner: existingOwner,
        expires_at: expiresAt
      };
    }
  } else {
    row = Math.max(sheet.getLastRow() + 1, 2);
  }

  var expiry = now + p.seconds * 1000;
  sheet.getRange(row, 1, 1, 4).setValues([[
    p.taskId, p.owner, expiry, new Date(now).toISOString()
  ]]);

  return {
    success: true,
    valid: true,
    task_id: p.taskId,
    owner: p.owner,
    expires_at: expiry
  };
}


function leaseHeartbeat_(ss, body) {
  var p = leaseParams_(body);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, p.taskId);

  if (!row) return { success: false, error: 'LEASE_NOT_FOUND' };

  var values = sheet.getRange(row, 2, 1, 2).getValues()[0];
  if (String(values[0]) !== p.owner) {
    return { success: false, error: 'LEASE_OWNER_MISMATCH' };
  }
  var storedExpiry = storedNonNegativeInteger_(values[1], 'task lease expiry in storage');
  if (storedExpiry <= Date.now()) {
    return { success: false, error: 'LEASE_EXPIRED' };
  }

  var now = Date.now();
  var expiry = now + p.seconds * 1000;
  sheet.getRange(row, 3, 1, 2).setValues([[
    expiry, new Date(now).toISOString()
  ]]);

  return { success: true, valid: true, expires_at: expiry };
}


function leaseCheck_(ss, body) {
  var p = leaseParams_(body);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, p.taskId);

  if (!row) {
    return { success: true, valid: false, error: 'LEASE_NOT_FOUND' };
  }

  var values = sheet.getRange(row, 2, 1, 2).getValues()[0];
  var expiresAt = storedNonNegativeInteger_(values[1], 'task lease expiry in storage');
  var valid = String(values[0]) === p.owner && expiresAt > Date.now();
  return { success: true, valid: valid, expires_at: expiresAt };
}


function leaseInspect_(ss, body) {
  requireString_(body.task_id, 'task_id');
  var taskId = String(body.task_id);
  var sheet = leaseSheet_(ss);
  var row = findRow_(sheet, 1, taskId);

  if (!row) {
    return { success: true, active: false, owner: null, expires_at: null };
  }

  var values = sheet.getRange(row, 2, 1, 2).getValues()[0];
  var owner = String(values[0] || '');
  var expiresAt = values[1] === '' ? 0 : storedNonNegativeInteger_(values[1], 'task lease expiry in storage');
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

  if (!row) {
    return { success: true, released: false, error: 'LEASE_NOT_FOUND' };
  }

  var owner = String(sheet.getRange(row, 2).getValue() || '');
  if (owner !== p.owner) {
    return { success: false, error: 'LEASE_OWNER_MISMATCH' };
  }

  sheet.deleteRow(row);
  return { success: true, released: true };
}


/* =========================================================
   GLOBAL RUNNER LEASE + FENCING
   ========================================================= */

function runnerLeaseParams_(body, requireFencingToken) {
  requireString_(body.owner, 'owner');
  var seconds = body.lease_seconds === undefined ? 180 : body.lease_seconds;
  if (typeof seconds !== 'number' || !isFinite(seconds) || Math.floor(seconds) !== seconds || seconds < 30 || seconds > 86400) {
    throw new Error('lease_seconds must be an integer between 30 and 86400');
  }

  var hasToken = body.fencing_token !== undefined;
  var token = hasToken
    ? positiveInteger_(body.fencing_token, 'fencing_token')
    : null;

  if (requireFencingToken && !hasToken) {
    throw new Error('fencing_token is required');
  }

  return {
    owner: String(body.owner).trim(),
    seconds: seconds,
    fencingToken: token
  };
}


function runnerLeaseSheet_(ss) {
  return ensureSheet_(ss, 'RunnerLease', [
    'lease_key', 'owner', 'expires_at_ms', 'fencing_token', 'updated_at'
  ]);
}


function runnerLeaseAcquire_(ss, body) {
  var p = runnerLeaseParams_(body, false);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');
  var now = Date.now();

  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);

  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  var currentOwner = String(values[0] || '');
  var expires = storedNonNegativeInteger_(values[1] === '' ? 0 : values[1], 'runner lease expiry in storage');
  var fencing = storedNonNegativeInteger_(values[2] === '' ? 0 : values[2], 'stored fencing token in storage');

  // An active lease blocks every new acquisition, including same-owner attempts.
  if (currentOwner && expires > now) {
    return {
      success: true,
      acquired: false,
      error: 'RUNNER_LEASE_ALREADY_HELD',
      expires_at: expires
    };
  }

  fencing += 1;
  var expiry = now + p.seconds * 1000;
  sheet.getRange(row, 1, 1, 5).setValues([[
    'platform', p.owner, expiry, fencing, new Date(now).toISOString()
  ]]);

  return {
    success: true,
    acquired: true,
    owner: p.owner,
    fencing_token: fencing,
    expires_at: expiry
  };
}


function runnerLeaseHeartbeat_(ss, body) {
  var p = runnerLeaseParams_(body, true);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');

  if (!row) {
    return { success: true, valid: false, error: 'RUNNER_LEASE_NOT_FOUND' };
  }

  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  var storedExpiry = storedNonNegativeInteger_(values[1], 'runner lease expiry in storage');
  var storedFence = storedNonNegativeInteger_(values[2], 'stored fencing token in storage');
  if (
    String(values[0] || '') !== p.owner ||
    storedFence !== p.fencingToken
  ) {
    return {
      success: true,
      valid: false,
      error: 'RUNNER_LEASE_OWNER_OR_FENCE_MISMATCH'
    };
  }
  if (storedExpiry <= Date.now()) {
    return { success: true, valid: false, error: 'RUNNER_LEASE_EXPIRED' };
  }

  var now = Date.now();
  var expiry = now + p.seconds * 1000;
  // Columns C:D are expires_at_ms and fencing_token.
  sheet.getRange(row, 3, 1, 2).setValues([[expiry, p.fencingToken]]);
  sheet.getRange(row, 5).setValue(new Date(now).toISOString());

  return {
    success: true,
    valid: true,
    expires_at: expiry,
    fencing_token: p.fencingToken
  };
}


function runnerLeaseCheck_(ss, body) {
  var p = runnerLeaseParams_(body, true);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');

  if (!row) {
    return { success: true, valid: false, error: 'RUNNER_LEASE_NOT_FOUND' };
  }

  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  var storedExpiry = storedNonNegativeInteger_(values[1], 'runner lease expiry in storage');
  var storedFence = storedNonNegativeInteger_(values[2], 'stored fencing token in storage');
  var valid =
    String(values[0] || '') === p.owner &&
    storedFence === p.fencingToken &&
    storedExpiry > Date.now();

  return {
    success: true,
    valid: valid,
    expires_at: storedExpiry
  };
}


function runnerLeaseRelease_(ss, body) {
  var p = runnerLeaseParams_(body, true);
  var sheet = runnerLeaseSheet_(ss);
  var row = findRow_(sheet, 1, 'platform');

  if (!row) return { success: true, released: false };

  var values = sheet.getRange(row, 2, 1, 3).getValues()[0];
  storedNonNegativeInteger_(values[1], 'runner lease expiry in storage');
  var storedFence = storedNonNegativeInteger_(values[2], 'stored fencing token in storage');
  if (
    String(values[0] || '') !== p.owner ||
    storedFence !== p.fencingToken
  ) {
    return {
      success: true,
      released: false,
      error: 'RUNNER_LEASE_OWNER_OR_FENCE_MISMATCH'
    };
  }

  // Keep the fencing token so the next owner receives a strictly larger token.
  sheet.getRange(row, 2, 1, 2).setValues([['', 0]]);
  sheet.getRange(row, 5).setValue(new Date().toISOString());

  return { success: true, released: true };
}


/* =========================================================
   MONITORING
   ========================================================= */

function monitorUpsert_(ss, body) {
  return monitorRecordUpsert_(ss, body, 'MonitoredItems', 'source', 'source_id');
}


function monitorAnalysisUpsert_(ss, body) {
  return monitorRecordUpsert_(ss, body, 'AnalysisResults', 'source', 'source_id');
}


function monitorRecordUpsert_(ss, body, sheetName, sourceField, idField) {
  requireCurrentRunnerFence_(ss, body);
  var record = body.record;

  if (!record || typeof record !== 'object' || Array.isArray(record)) {
    throw new Error('record must be an object');
  }

  requireString_(record[sourceField], sourceField);
  requireString_(record[idField], idField);

  var source = String(record[sourceField]).trim().toLowerCase();
  var sourceId = String(record[idField]).trim();
  var sourceGroup = typeof record.source_group === 'string' ? record.source_group.trim().toLowerCase() : '';
  var sourceInstance = typeof record.source_instance === 'string' ? record.source_instance.trim().toLowerCase() : '';
  // Lemmy IDs are instance-local. Include both instance and community when supplied;
  // other sources retain their existing source_group namespace contract.
  var key = sourceInstance
    ? source + ':' + sourceInstance + (sourceGroup ? ':' + sourceGroup : '') + ':' + sourceId
    : (sourceGroup ? source + ':' + sourceGroup + ':' + sourceId : source + ':' + sourceId);

  var sheet = ensureSheet_(ss, sheetName, [
    'record_key', 'source', 'source_id', 'record_json', 'updated_at'
  ]);
  var row = findRow_(sheet, 1, key);
  // Migrate older keys in place. For Lemmy, accept both the original bare key
  // and the V5 community-only key, but only when there is no instance collision.
  var legacyKeys = [];
  if (sourceInstance && sourceGroup) legacyKeys.push(source + ':' + sourceGroup + ':' + sourceId);
  legacyKeys.push(source + ':' + sourceId);
  if (!row) {
    for (var legacyIndex = 0; legacyIndex < legacyKeys.length; legacyIndex++) {
      var legacyRow = findRow_(sheet, 1, legacyKeys[legacyIndex]);
      if (!legacyRow) continue;

      // For instance-scoped records, migrate only when the stored payload
      // explicitly identifies the same instance. An old unscoped row must not
      // be silently assigned to whichever instance happens to arrive first.
      if (sourceInstance) {
        var legacyJson = sheet.getRange(legacyRow, 4).getValue();
        var legacyRecord = null;
        try { legacyRecord = JSON.parse(String(legacyJson || '')); } catch (ignore) {}
        var legacyInstance = legacyRecord && typeof legacyRecord.source_instance === 'string'
          ? legacyRecord.source_instance.trim().toLowerCase()
          : '';
        if (!legacyInstance || legacyInstance !== sourceInstance) continue;
      }

      row = legacyRow;
      sheet.getRange(row, 1).setValue(key);
      break;
    }
  }
  var inserted = !row;
  if (!row) row = Math.max(sheet.getLastRow() + 1, 2);

  sheet.getRange(row, 1, 1, 5).setValues([[
    key,
    source,
    sourceId,
    JSON.stringify(record),
    new Date().toISOString()
  ]]);

  return {
    success: true,
    inserted: inserted,
    record_key: key,
    sheet: sheetName
  };
}


function requireCurrentRunnerFence_(ss, body) {
  requireString_(body.owner, 'owner');
  var token = positiveInteger_(body.fencing_token, 'fencing_token');
  var leaseSheet = runnerLeaseSheet_(ss);
  var leaseRow = findRow_(leaseSheet, 1, 'platform');

  if (!leaseRow) throw new Error('RUNNER_LEASE_NOT_FOUND');

  var lease = leaseSheet.getRange(leaseRow, 2, 1, 3).getValues()[0];
  var storedExpiry = storedNonNegativeInteger_(lease[1], 'runner lease expiry in storage');
  var storedFence = storedNonNegativeInteger_(lease[2], 'stored fencing token in storage');
  if (
    String(lease[0] || '') !== String(body.owner).trim() ||
    storedFence !== token
  ) {
    throw new Error('STALE_RUNNER_FENCE');
  }
  if (storedExpiry <= Date.now()) {
    throw new Error('RUNNER_LEASE_EXPIRED');
  }
}


/* =========================================================
   SHEET + VALIDATION HELPERS
   ========================================================= */

function leaseParams_(body) {
  requireString_(body.task_id, 'task_id');
  requireString_(body.owner, 'owner');
  var seconds = body.lease_seconds === undefined ? 180 : body.lease_seconds;
  if (typeof seconds !== 'number' || !isFinite(seconds) || Math.floor(seconds) !== seconds || seconds < 30 || seconds > 86400) {
    throw new Error('lease_seconds must be an integer between 30 and 86400');
  }

  return {
    taskId: String(body.task_id).trim(),
    owner: String(body.owner).trim(),
    seconds: Math.floor(seconds)
  };
}


function leaseSheet_(ss) {
  return ensureSheet_(ss, 'ExecutionLeases', [
    'task_id', 'owner', 'expires_at_ms', 'updated_at'
  ]);
}


function ensureSheet_(ss, name, headers) {
  var sheet = ss.getSheetByName(name);
  if (!sheet) sheet = ss.insertSheet(name);

  if (sheet.getLastRow() === 0) {
    sheet.getRange(1, 1, 1, headers.length).setValues([headers]);
    return sheet;
  }

  // Fill missing header cells without overwriting existing sheet data.
  var current = sheet.getRange(1, 1, 1, headers.length).getValues()[0];
  for (var i = 0; i < headers.length; i++) {
    if (current[i] === '' || current[i] === null) {
      sheet.getRange(1, i + 1).setValue(headers[i]);
    }
  }

  return sheet;
}


function findRow_(sheet, column, value) {
  // Scan in bounded chunks: avoids TextFinder's opaque service failures and
  // avoids loading an entire large column into memory in one Apps Script call.
  if (!sheet) throw new Error('findRow_ requires a valid sheet');
  var col = Number(column);
  if (!isFinite(col) || col < 1 || Math.floor(col) !== col) {
    throw new Error('findRow_ column must be a positive integer');
  }
  if (value === undefined || value === null) {
    throw new Error('findRow_ value must not be null or undefined');
  }

  var last = sheet.getLastRow();
  if (!isFinite(last) || last < 2) return 0;

  var target = String(value);
  var chunkSize = 500;
  for (var start = 2; start <= last; start += chunkSize) {
    var count = Math.min(chunkSize, last - start + 1);
    var values = sheet.getRange(start, col, count, 1).getValues();
    for (var i = 0; i < values.length; i++) {
      var cell = values[i][0];
      if (cell !== null && cell !== undefined && String(cell) === target) {
        return start + i;
      }
    }
  }
  return 0;
}


function requireString_(value, name) {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new Error(name + ' must be a non-empty string');
  }
  return value.trim();
}


function positiveInteger_(value, name) {
  if (
    typeof value !== 'number' ||
    !isFinite(value) ||
    value < 1 ||
    Math.floor(value) !== value
  ) {
    throw new Error(name + ' must be a positive integer');
  }
  return value;
}


function nonNegativeInteger_(value, name) {
  if (
    typeof value !== 'number' ||
    !isFinite(value) ||
    value < 0 ||
    Math.floor(value) !== value
  ) {
    throw new Error(name + ' must be a non-negative integer');
  }
  return value;
}


function storedNonNegativeInteger_(value, name) {
  if (
    typeof value !== 'number' ||
    !isFinite(value) ||
    value < 0 ||
    Math.floor(value) !== value
  ) {
    throw new Error(name + ' must be a non-negative integer');
  }
  return value;
}


function diagnosticText_(value, maxLength) {
  if (value === undefined || value === null) return '';
  var text = String(value);
  if (/^[=+\-@]/.test(text)) text = "'" + text;
  var limit = (typeof maxLength === 'number' && maxLength > 0) ? Math.floor(maxLength) : 500;
  return text.slice(0, limit);
}


function diagnosticNumber_(value) {
  if (value === undefined || value === null || value === '') return '';
  var number = Number(value);
  return isFinite(number) ? number : '';
}


function redactSecrets_(value) {
  var text = String(value === undefined || value === null ? '' : value);
  try {
    var props = PropertiesService.getScriptProperties();
    var secrets = [
      props.getProperty('UWP_API_TOKEN'),
      props.getProperty('UWP_SPREADSHEET_ID')
    ];
    for (var i = 0; i < secrets.length; i++) {
      var secret = secrets[i];
      if (secret && String(secret).length > 0) {
        text = text.split(String(secret)).join('[REDACTED]');
      }
    }
  } catch (ignored) {
    // Diagnostics must never fail merely because secret lookup failed.
  }
  return text;
}


function appendDiagnostic_(requestId, action, err, lockWaitMs, totalMs) {
  var props = PropertiesService.getScriptProperties();
  var spreadsheetId = props.getProperty('UWP_SPREADSHEET_ID');
  if (!spreadsheetId) return;
  var ss = SpreadsheetApp.openById(spreadsheetId);
  var sheet = ensureSheet_(ss, 'UWP_ERROR_DIAGNOSTICS', [
    'timestamp', 'request_id', 'action', 'error_type',
    'error', 'stack', 'lock_wait_ms', 'total_ms'
  ]);
  var stack = redactSecrets_(err && err.stack ? err.stack : '');
  var safeMessage = redactSecrets_(safeError_(err));
  var row = Math.max(sheet.getLastRow() + 1, 2);
  sheet.getRange(row, 1, 1, 8).setValues([[
    new Date().toISOString(),
    diagnosticText_(requestId, 100),
    diagnosticText_(action, 80),
    diagnosticText_(err && err.name ? err.name : 'Error', 80),
    diagnosticText_(safeMessage, 500),
    diagnosticText_(stack, 4000),
    diagnosticNumber_(lockWaitMs),
    diagnosticNumber_(totalMs)
  ]]);
}


function constantTimeEquals_(a, b) {
  a = String(a);
  b = String(b);
  if (a.length !== b.length) return false;

  var diff = 0;
  for (var i = 0; i < a.length; i++) {
    diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  }
  return diff === 0;
}


function safeError_(err) {
  var message = err && err.message ? err.message : err;
  return redactSecrets_(String(message).slice(0, 300));
}


function json_(value) {
  return ContentService
    .createTextOutput(JSON.stringify(value))
    .setMimeType(ContentService.MimeType.JSON);
}