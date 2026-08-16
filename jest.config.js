// Bound worker concurrency to keep ts-jest from OOM'ing the dev box.
// Override with JEST_MAX_WORKERS=N for CI machines with dedicated RAM.
const maxWorkers = process.env.JEST_MAX_WORKERS || '25%';

/** @type {import('jest').Config} */
module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  testMatch: ['<rootDir>/test/**/*.test.ts'],
  testTimeout: 15_000,
  maxWorkers,
  workerIdleMemoryLimit: '512MB',
  transform: {
    // tsconfig.jest.json adds the `paths` fallback ts-jest needs to resolve
    // distributed-core's exports-map-only sub-paths. See the comment there.
    '^.+\\.tsx?$': [
      'ts-jest',
      {
        tsconfig: 'tsconfig.jest.json',
        diagnostics: { ignoreCodes: [151002] },
      },
    ],
  },
  collectCoverageFrom: ['src/**/*.ts'],
};
