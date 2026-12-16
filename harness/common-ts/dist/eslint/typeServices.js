function isCurrentSourceText(programText, currentText) {
    // The parser represents a leading hashbang as a same-length line comment in its Program.
    return (programText === currentText ||
        (currentText.startsWith('#!') && programText === `//${currentText.slice(2)}`));
}
function hasTypeServices(value) {
    if (typeof value !== 'object' ||
        value === null ||
        !('program' in value) ||
        !('esTreeNodeToTSNodeMap' in value))
        return false;
    const program = value.program;
    const map = value.esTreeNodeToTSNodeMap;
    return (typeof program === 'object' &&
        program !== null &&
        'getSourceFile' in program &&
        typeof program.getSourceFile === 'function' &&
        'getCompilerOptions' in program &&
        typeof program.getCompilerOptions === 'function' &&
        'getModeForUsageLocation' in program &&
        typeof program.getModeForUsageLocation === 'function' &&
        typeof map === 'object' &&
        map !== null &&
        'get' in map &&
        typeof map.get === 'function');
}
export function requireTypeServices(sourceCode, compiler) {
    const services = sourceCode.parserServices;
    if (!hasTypeServices(services))
        throw new Error('The relative-near-import rule requires parser services with a TypeScript program and AST map.');
    const sourceFile = services.esTreeNodeToTSNodeMap.get(sourceCode.ast);
    if (!sourceFile ||
        !compiler.isSourceFile(sourceFile) ||
        services.program.getSourceFile(sourceFile.fileName) !== sourceFile ||
        !isCurrentSourceText(sourceFile.text, sourceCode.text))
        throw new Error('The parser program must own the current linted source file.');
    return { ...services, sourceFile };
}
export function currentImportNode(services, site, compiler) {
    const node = services.esTreeNodeToTSNodeMap.get(site.node);
    const owner = services.esTreeNodeToTSNodeMap.get(site.owner);
    if (!node ||
        !owner ||
        !compiler.isStringLiteralLike(node) ||
        node.getSourceFile() !== services.sourceFile ||
        owner.getSourceFile() !== services.sourceFile ||
        node.text !== site.specifier ||
        node.getStart(services.sourceFile) !== site.node.range[0] ||
        node.end !== site.node.range[1])
        throw new Error('The parser AST map must provide the current module source and owner.');
    return node;
}
