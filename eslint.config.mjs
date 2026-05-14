// ESLint v9 flat config — installed wave11-e.
//
// TypeScript-eslint recommended on top of eslint:recommended.
// Style rules relaxed to warnings so baseline passes clean.
// The vitest-ban rule is an error — this repo uses Jest.

import js from '@eslint/js';
import tseslint from 'typescript-eslint';

export default tseslint.config(
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    files: ['src/**/*.ts', 'test/**/*.ts'],
    rules: {
      // TypeScript compiler covers this; avoid false-positives on TS globals.
      'no-undef': 'off',
      // Relax style rules to warnings so pre-existing code doesn't block CI.
      '@typescript-eslint/no-explicit-any': 'warn',
      '@typescript-eslint/no-unused-vars': [
        'warn',
        {
          argsIgnorePattern: '^_',
          varsIgnorePattern: '^_',
          destructuredArrayIgnorePattern: '^_',
          caughtErrorsIgnorePattern: '^_',
        },
      ],
      '@typescript-eslint/no-require-imports': 'warn',
      // Ban vitest — this repo uses Jest.
      'no-restricted-imports': [
        'error',
        {
          paths: [
            {
              name: 'vitest',
              message: "This repo uses Jest. Don't import from vitest.",
            },
          ],
        },
      ],
    },
  },
);
