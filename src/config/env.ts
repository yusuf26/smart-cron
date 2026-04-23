import 'dotenv/config';

function optional(key: string, defaultVal = ''): string {
  return process.env[key] ?? defaultVal;
}

const env = {
  redis: {
    host: optional('REDIS_HOST', '127.0.0.1'),
    port: parseInt(optional('REDIS_PORT', '6379'), 10),
    password: optional('REDIS_PASSWORD') || undefined,
    db: parseInt(optional('REDIS_DB', '0'), 10),
  },

  mysql: {
    host: optional('MYSQL_HOST', '127.0.0.1'),
    port: parseInt(optional('MYSQL_PORT', '3306'), 10),
    user: optional('MYSQL_USER', 'root'),
    password: optional('MYSQL_PASSWORD'),
    database: optional('MYSQL_DATABASE', 'dotms'),
    poolMin: parseInt(optional('MYSQL_POOL_MIN', '2'), 10),
    poolMax: parseInt(optional('MYSQL_POOL_MAX', '10'), 10),
  },

  couchdb: {
    url: optional('COUCHDB_URL', 'http://localhost:5984'),
    user: optional('COUCHDB_USER', 'admin'),
    password: optional('COUCHDB_PASSWORD'),
    // smart-cron internal databases
    configDb: optional('COUCHDB_CONFIG_DB', 'smart_cron_config'),
    configDocId: optional('COUCHDB_CONFIG_DOC_ID', '1af93f3ed6ca343ae67fa4713bf20427'),
    logDb: optional('COUCHDB_LOG_DB', 'smart_cron_logs'),
    bucketDb: optional('COUCHDB_BUCKET_DB', 'smart_cron_bucket'),
    // smart-platform shared databases
    appLogsDb: optional('COUCHDB_APP_LOGS_DB', 'smart-logs'),
    appTransactionsDb: optional('COUCHDB_APP_TRANSACTIONS_DB', 'smart-transactions'),
    appBucketDb: optional('COUCHDB_APP_BUCKET_DB', 'smart-bucket'),
    libsDb: optional('COUCHDB_LIBS_DB', 'smart-libs'),
    assetDb: optional('COUCHDB_ASSET_DB', 'smart-asset'),
    masterDb: optional('COUCHDB_MASTER_DB', 'smart-master'),
    usersDb: optional('COUCHDB_USERS_DB', 'smart-users'),
  },

  mode: optional('MODE', 'development'),

  api: {
    port: parseInt(optional('API_PORT', '3100'), 10),
    host: optional('API_HOST', '0.0.0.0'),
  },

  bullmq: {
    prefix: optional('BULLMQ_PREFIX', 'smart-cron'),
    defaultConcurrency: parseInt(optional('BULLMQ_CONCURRENCY_DEFAULT', '2'), 10),
  },
} as const;

export type Env = typeof env;
export default env;
