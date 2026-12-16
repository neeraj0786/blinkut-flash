// Runs each service as its own process (own port, own DB) in one container. docker-compose.yml runs
// them as separate containers instead. A crashed service is restarted.
const { spawn } = require('node:child_process');
const services = [['inventory', 4101], ['catalog', 4102], ['checkout', 4103], ['payments', 4104], ['notifier', 0], ['gateway', Number(process.env.PORT || 8080)]];
const run = ([name, port]) => {
  const p = spawn(process.execPath, ['--disable-warning=ExperimentalWarning', `services/${name}.js`], { stdio: 'inherit', env: { ...process.env, PORT: String(port) } });
  p.on('exit', (code) => { console.error(JSON.stringify({ level: 'error', service: 'supervisor', msg: `${name} exited ${code}, restarting` })); setTimeout(() => run([name, port]), 1000); });
};
services.forEach(run);
