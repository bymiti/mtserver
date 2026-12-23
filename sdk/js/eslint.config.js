import jsdoc from 'eslint-plugin-jsdoc';

const globals = Object.fromEntries(
  // What browsers and Node both have, and all that src may use.
  [
    'WebSocket', 'TextEncoder', 'TextDecoder', 'URL', 'clearTimeout', 'performance', 'queueMicrotask', 'setTimeout',
  ].map((name) => [name, 'readonly']),
);

export default [
  { linterOptions: { reportUnusedDisableDirectives: 'error' } },
  {
    files: ['**/*.js'],
    languageOptions: { ecmaVersion: 2024, sourceType: 'module', globals },
    rules: {
      'array-callback-return': 'error',
      'consistent-return': 'error',
      'constructor-super': 'error',
      'default-case-last': 'error',
      eqeqeq: 'error',
      'getter-return': 'error',
      'no-cond-assign': 'error',
      'no-const-assign': 'error',
      'no-constant-binary-expression': 'error',
      'no-debugger': 'error',
      'no-dupe-class-members': 'error',
      'no-dupe-else-if': 'error',
      'no-dupe-keys': 'error',
      'no-duplicate-case': 'error',
      'no-empty': 'error',
      'no-fallthrough': 'error',
      'no-func-assign': 'error',
      'no-import-assign': 'error',
      'no-promise-executor-return': 'error',
      'no-redeclare': 'error',
      'no-self-assign': 'error',
      'no-self-compare': 'error',
      'no-shadow-restricted-names': 'error',
      'no-this-before-super': 'error',
      'no-throw-literal': 'error',
      'no-undef': 'error',
      'no-unreachable': 'error',
      'no-unsafe-finally': 'error',
      'no-unused-private-class-members': 'error',
      'no-unused-vars': 'error',
      'no-useless-escape': 'error',
      'no-var': 'error',
      'object-shorthand': 'error',
      'prefer-const': 'error',
      'require-yield': 'error',
      'use-isnan': 'error',
      'valid-typeof': 'error',
    },
  },
  { ...jsdoc.configs['flat/recommended-error'], files: ['src/**/*.js'] },
  {
    files: ['src/**/*.js'],
    settings: { jsdoc: { mode: 'typescript' } },
    rules: {
      // Any type is a deliberate choice here: values are whatever a game sends.
      'jsdoc/reject-any-type': 'off',
      'jsdoc/reject-function-type': 'off',
      'jsdoc/require-jsdoc': ['error', { publicOnly: true, require: { ClassDeclaration: true, MethodDefinition: true } }],
    },
  },
  {
    files: ['test/**/*.js'],
    languageOptions: { globals: { ...globals, process: 'readonly', Buffer: 'readonly', setImmediate: 'readonly' } },
  },
];
