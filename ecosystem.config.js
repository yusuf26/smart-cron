'use strict';

module.exports = {
  apps: [
    {
      name: 'smart-cron',
      script: 'dist/index.js',  // run compiled output
      instances: 1,             // must be 1 — cron must not run in parallel
      exec_mode: 'fork',
      watch: false,
      autorestart: true,
      max_restarts: 10,
      restart_delay: 3000,
      env: {
        NODE_ENV: 'production',
      },
      env_development: {
        NODE_ENV: 'development',
      },
      log_date_format: 'YYYY-MM-DD HH:mm:ss',
      error_file: 'logs/err.log',
      out_file: 'logs/out.log',
      merge_logs: true,
    },
  ],
};
