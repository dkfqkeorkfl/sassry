import grantSchema from '#common-ts/schemas/grants.schema' with { type: 'json' };
const approvalIdPattern = new RegExp(grantSchema.definitions.item.properties.id.pattern, 'u');
export function isValidApprovalId(value) {
    return approvalIdPattern.test(value);
}
