module.exports = {
  apps: [
    {
      name: "pdf-processor",
      script: "src/server.js",
      cwd: __dirname,
      instances: 1,
      exec_mode: "fork",
      env: {
        NODE_ENV: "production"
      },
      max_restarts: 10,
      exp_backoff_restart_delay: 500,
      time: true
    }
  ]
};
