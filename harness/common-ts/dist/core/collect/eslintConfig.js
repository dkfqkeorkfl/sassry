import { createValidator } from '../pure/validation.js';
const hasConfigStructure = createValidator({
    type: 'object',
    properties: {
        languageOptions: { type: 'object' },
        rules: { type: 'object' },
    },
});
export async function calculateRepositoryConfig(host, file) {
    const input = await host.calculateConfigForFile(file);
    if (input === undefined)
        return undefined;
    if (!hasConfigStructure(input))
        throw new Error('Invalid calculated ESLint configuration.');
    return input;
}
