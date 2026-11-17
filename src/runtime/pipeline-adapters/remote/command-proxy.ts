import { runRemoteCommandProxy } from './linkProxy.js';
const args = process.argv.slice(2), values: Record<string, string> = {};
for (let i = 0; i < args.length; i += 2) {
  const name = args[i]!, value = args[i + 1];
  if (!['--config', '--peer', '--store-root'].includes(name) || !value || value.startsWith('--') || name in values) throw new Error('Invalid command proxy options');
  values[name] = value;
}
if (!values['--config'] || !values['--peer']) throw new Error('Command proxy requires config and peer');
runRemoteCommandProxy({ configFile: values['--config'], peerId: values['--peer'], storeRoot: values['--store-root'] })
  .then(code => { process.exitCode = code; }).catch(error => { console.error(error.message); process.exitCode = 1; });
