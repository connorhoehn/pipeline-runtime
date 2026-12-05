// Lets the tests' child processes (submitters, supervisors) load the TypeScript
// sources directly: `node -r test/local/ts-register.js src/local/supervisor-main.ts`.
/* eslint-disable */
const fs = require('node:fs');
const ts = require('typescript');
require.extensions['.ts'] = function (module, filename) {
  const out = ts.transpileModule(fs.readFileSync(filename, 'utf8'), {
    fileName: filename,
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, esModuleInterop: true },
  }).outputText;
  module._compile(out, filename);
};
