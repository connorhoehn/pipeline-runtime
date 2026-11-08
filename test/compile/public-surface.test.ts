// Guards the /compile subpath surface (added 1.6.0). Growing this list is a
// minor; removing or renaming an entry is a major.

import * as root from '../../src/index';
import * as durable from '../../src/durable';
import * as compile from '../../src/compile';
import pkg from '../../package.json';

describe('compile subpath — runtime exports', () => {
  it('exports exactly this list', () => {
    expect(Object.keys(compile).sort()).toEqual([
      'FAN_OUT_ITEM_ID',
      'FanOutError',
      'expandEach',
      'fanOutChildId',
      'fanOutForkId',
      'fanOutJoinId',
      'parseFanOutChildId',
      'validateFanOutItems',
    ]);
  });

  it('is not part of the root or /durable surface', () => {
    for (const k of Object.keys(compile)) {
      expect(k in root).toBe(false);
      expect(k in durable).toBe(false);
    }
  });

  it('is served by the exports map', () => {
    expect(pkg.exports['./compile']).toEqual({ types: './dist/compile/index.d.ts', default: './dist/compile/index.js' });
    expect(pkg.typesVersions['*'].compile).toEqual(['dist/compile/index.d.ts']);
  });
});
