{{/*
Mongosh --eval body for the in-cluster setup Job.
Hashed into the Job name so an index/script change creates a new Job.
*/}}
{{- define "mongodb-store.initEval" -}}
db = db.getSiblingDB('$MONGODB_DATABASE_NAME');

// Create collections if they don't exist
if (!db.getCollectionNames().includes('$MONGODB_COLLECTION_NAME')) {
  db.createCollection('$MONGODB_COLLECTION_NAME');
  print('Created collection: $MONGODB_COLLECTION_NAME');
} else {
  print('Collection already exists: $MONGODB_COLLECTION_NAME');
}

if (!db.getCollectionNames().includes('$MONGODB_TOKEN_COLLECTION_NAME')) {
  db.createCollection('$MONGODB_TOKEN_COLLECTION_NAME');
  print('Created collection: $MONGODB_TOKEN_COLLECTION_NAME');
} else {
  print('Collection already exists: $MONGODB_TOKEN_COLLECTION_NAME');
}

if (!db.getCollectionNames().includes('$MONGODB_MAINTENANCE_EVENT_COLLECTION_NAME')) {
  db.createCollection('$MONGODB_MAINTENANCE_EVENT_COLLECTION_NAME');
  print('Created collection: $MONGODB_MAINTENANCE_EVENT_COLLECTION_NAME');
} else {
  print('Collection already exists: $MONGODB_MAINTENANCE_EVENT_COLLECTION_NAME');
}

// createIndex if missing; collMod if expireAfterSeconds changed
function ensureTTL(collName, field) {
  var raw = '$MONGODB_COLLECTION_EXPIRY_SECONDS';
  var secs = Number(raw);
  if (raw === '' || !Number.isInteger(secs) || secs < 0) {
    throw new Error('MONGODB_COLLECTION_EXPIRY_SECONDS must be a non-negative integer, got ' + JSON.stringify(raw));
  }
  var key = {};
  key[field] = 1;
  var existing = db.getCollection(collName).getIndexes().find(function(idx) {
    return idx.key && idx.key[field] === 1 && Object.keys(idx.key).length === 1;
  });
  if (!existing) {
    db.getCollection(collName).createIndex(key, { expireAfterSeconds: secs });
    print('Created TTL index ' + collName + '.' + field + '=' + secs);
  } else if (existing.expireAfterSeconds != secs) {
    var res = db.runCommand({
      collMod: collName,
      index: { name: existing.name, expireAfterSeconds: secs }
    });
    if (res.ok !== 1) {
      throw new Error('collMod failed for ' + collName + ': ' + tojson(res));
    }
    print('Updated TTL index ' + collName + '.' + field + '=' + secs);
  } else {
    print('TTL index ' + collName + '.' + field + ' already ' + secs);
  }
}
{{- if dig "faultQuarantine" "enabled" false (.Values.global | default dict) }}
// fault-quarantine is enabled, so a drain or a quarantine can outlast the expiry. The components
// then delete the expired health events and keep those of drains in progress and of open
// quarantines. The TTL index would delete those too, so it is dropped. Without fault-quarantine
// no node is quarantined or drained, and ensureTTL keeps the index.
function dropTTL(collName, field) {
  var existing = db.getCollection(collName).getIndexes().find(function(idx) {
    return idx.key && idx.key[field] === 1 && Object.keys(idx.key).length === 1 && idx.expireAfterSeconds != null;
  });
  if (existing) {
    db.getCollection(collName).dropIndex(existing.name);
    print('Dropped TTL index ' + collName + '.' + field);
  } else {
    print('No TTL index on ' + collName + '.' + field);
  }
}
dropTTL('$MONGODB_COLLECTION_NAME', 'createdAt');
// The cleanup looks up the event that ended a node's quarantine.
db.$MONGODB_COLLECTION_NAME.createIndex({
  'healthevent.nodename': 1,
  'healtheventstatus.nodequarantined': 1,
  'createdAt': 1
});
{{- else }}
ensureTTL('$MONGODB_COLLECTION_NAME', 'createdAt');
{{- end }}
ensureTTL('$MONGODB_MAINTENANCE_EVENT_COLLECTION_NAME', 'actualEndTime');

// Non-TTL indexes (MongoDB handles identical duplicates gracefully)
db.$MONGODB_COLLECTION_NAME.createIndex({ 'createdAt': 1, '_id': 1 });
// Derived state and recovery history lookups, scoped to one rule and node.
db.$MONGODB_COLLECTION_NAME.createIndex({
  'healthevent.agent': 1,
  'healthevent.checkname': 1,
  'healthevent.nodename': 1,
  'createdAt': -1
}, { name: 'idx_health_events_analyzer_lookup' });
db.$MONGODB_COLLECTION_NAME.createIndex({
  'healthevent.agent': 1,
  'healthevent.componentclass': 1,
  'healthevent.checkname': 1,
  'healthevent.nodename': 1,
  'healthevent.version': 1,
  'createdAt': 1,
  '_id': 1,
});
db.$MONGODB_MAINTENANCE_EVENT_COLLECTION_NAME.createIndex(
  { 'scheduledStartTime': 1 },
);
db.$MONGODB_MAINTENANCE_EVENT_COLLECTION_NAME.createIndex(
  { 'cspStatus': 1 },
);
db.$MONGODB_COLLECTION_NAME.createIndex({
  'healthevent.nodename': 1,
  'healthevent.entitiesimpacted.entitytype': 1,
  'healthevent.entitiesimpacted.entityvalue': 1,
  'healthevent.generatedtimestamp.seconds': 1
});
// Health-events-analyzer scopes every rule to one node and one time window.
// The index above is multikey on entitiesimpacted, so it emits several keys per
// document. These two are not multikey and emit one key per document, and they
// put the equality fields the rules filter on ahead of the time range.
// 16 of the 22 shipped rules filter on ishealthy.
db.$MONGODB_COLLECTION_NAME.createIndex({
  'healthevent.nodename': 1,
  'healthevent.ishealthy': 1,
  'healthevent.generatedtimestamp.seconds': 1
});
// MultipleRemediations is the only rule reading faultremediated, and the only
// one with a 7-day window, so it examines the most documents of any rule.
db.$MONGODB_COLLECTION_NAME.createIndex({
  'healthevent.nodename': 1,
  'healtheventstatus.faultremediated.value': 1,
  'healthevent.isfatal': 1,
  'healthevent.generatedtimestamp.seconds': 1
});

{{ include "nvsentinel.mongoIdempotencyIndexEval" . }}
{{- if .Values.mongodb.tls.enabled }}
// Create X.509 users (TLS only)
var userExists = db.getSiblingDB('\$external').getUser('$MONGODB_APPLICATION_USER_DN');
if (userExists) {
  print('User already exists, skipping creation.');
} else {
  print('Creating new X.509 user...');
  db.getSiblingDB('\$external').runCommand({
    createUser: '$MONGODB_APPLICATION_USER_DN',
    roles: [{ role: 'readWrite', db: '$MONGODB_DATABASE_NAME' }]
  });
  print('X.509 user created successfully.');
}
var dgxcopsUserExists = db.getSiblingDB('\$external').getUser('$MONGODB_DGXCOPS_USER_DN');
if (dgxcopsUserExists) {
  print('Dgxcops user already exists, skipping creation.');
} else {
  print('Creating new dgxcops X.509 user...');
  db.getSiblingDB('\$external').runCommand({
    createUser: '$MONGODB_DGXCOPS_USER_DN',
    roles: [{ role: 'read', db: '$MONGODB_DATABASE_NAME' }]
  });
  print('Dgxcops X.509 user created successfully.');
}
{{- else }}
// Create SCRAM application user (non-TLS mode)
var scramUser = db.getUser('$MONGODB_SCRAM_APP_USERNAME');
if (scramUser) {
  print('SCRAM application user already exists, updating password...');
  db.changeUserPassword('$MONGODB_SCRAM_APP_USERNAME', '$MONGODB_SCRAM_APP_PASSWORD');
  print('SCRAM application user password updated.');
} else {
  print('Creating SCRAM application user...');
  db.createUser({
    user: '$MONGODB_SCRAM_APP_USERNAME',
    pwd: '$MONGODB_SCRAM_APP_PASSWORD',
    roles: [{ role: 'readWrite', db: '$MONGODB_DATABASE_NAME' }]
  });
  print('SCRAM application user created successfully.');
}
{{- end }}
{{- end }}

{{/*
replSetResizeOplog must run with directConnection against each member.
An existing replica set stores capped size in WiredTiger metadata, so extraFlags
and rs0.configuration do not resize a member that already has data. Those
startup settings still set the size for a new empty data directory (replaced
PVC, new replica).
*/}}
{{- define "mongodb-store.oplogEval" -}}
var raw = '$MONGODB_OPLOG_SIZE_MB';
var mb = Number(raw);
if (raw === '' || !Number.isInteger(mb) || mb < 990) {
  throw new Error('MONGODB_OPLOG_SIZE_MB must be an integer >= 990, got ' + JSON.stringify(raw));
}
var allowShrink = ('$MONGODB_OPLOG_ALLOW_SHRINK' === 'true');
var hello = db.hello();
var stats = db.getSiblingDB('local').oplog.rs.stats();
var currentMB = Math.floor(Number(stats.maxSize) / (1024 * 1024));
print('Oplog resize on ' + (hello.me || 'unknown') + ' currentMB=' + currentMB + ' targetMB=' + mb + ' allowShrink=' + allowShrink);
if (!allowShrink && currentMB >= mb) {
  print('Oplog already ' + currentMB + ' MB (>= ' + mb + '); skip resize to avoid truncating the window');
} else {
  var res = db.adminCommand({ replSetResizeOplog: 1, size: mb });
  if (res.ok !== 1) {
    throw new Error('replSetResizeOplog failed: ' + tojson(res));
  }
  print('Oplog resized to ' + mb + ' MB');
}
{{- end }}
