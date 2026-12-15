import markdown from '@eslint/markdown';
import { defineConfig, globalIgnores } from 'eslint/config';
import jsonc from 'eslint-plugin-jsonc';

export default defineConfig(
  globalIgnores([
    // 빌드 산출물
    'target/**',
  ]),
  {
    name: 'workspace/json-duplicate-keys',
    files: ['**/*.{json,jsonc}'],
    plugins: { jsonc },
    language: 'jsonc/x',
    // JSON.parse는 중복 키의 마지막 값만 남겨 앞의 값이 조용히 사라진다.
    rules: { 'jsonc/no-dupe-keys': 'error' },
  },
  {
    name: 'workspace/markdown',
    files: ['**/*.md'],
    extends: [markdown.configs.recommended],
    language: 'markdown/gfm',
    languageOptions: { frontmatter: 'yaml' },
  },
);
