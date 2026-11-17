/** Quote literal paths for Bash; Windows native paths also work in Git Bash with forward slashes. */
export function bashClientCommand(node: string, client: string, platform: NodeJS.Platform = process.platform): string {
  const quote = (value: string) => `'${(platform === 'win32' ? value.replace(/\\/g, '/') : value).replace(/'/g, `'"'"'`)}'`;
  return `${quote(node)} ${quote(client)}`;
}

export function piShellGuidance(platform: NodeJS.Platform = process.platform): string {
  return [
    'Host shell guidance for Pi: the built-in bash tool takes Bash/POSIX syntax, regardless of the host OS. Do not send PowerShell invocation operators (&), cmdlets, or $env: expressions to bash. An optional powershell tool, when actually available, takes PowerShell syntax; extension tools follow their own documented shell.',
    ...(platform === 'win32' ? [
      'This Pi process is native Windows, not WSL. Native Windows Pi normally resolves Git Bash for its bash tool. Quote executable/script paths using forward-slash Windows paths, for example \'D:/Runtime/node.exe\' \'F:/Package/client.cjs\' status. Use the host-supplied paths, not these illustrative ones. Do not guess /mnt/d or other WSL mount paths. If a configured/custom shell differs, inspect that tool\'s environment instead of guessing mount mappings.',
    ] : ['Use the host-supplied native paths in this environment; do not infer Windows drive mappings.']),
    'Prefer Node filesystem APIs for portable file reads and JSON assertions. Keep message contents as literal arguments; do not evaluate them as shell code.',
  ].join('\n');
}
