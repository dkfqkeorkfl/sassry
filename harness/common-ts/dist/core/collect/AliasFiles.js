import { lstatSync, readFileSync, realpathSync } from 'node:fs';
import path from 'node:path';
import { selectedEntryDiagnostics } from './selection.js';
import { isWithin } from './isWithin.js';
export class AliasFiles {
    entries;
    root;
    basePath;
    constructor(repositoryRoot, basePath, entries) {
        this.entries = entries;
        this.root = realpathSync(repositoryRoot);
        if (!path.isAbsolute(basePath) || !isWithin(path.resolve(repositoryRoot), basePath))
            throw new Error('basePath must be an absolute directory inside repoRoot.');
        this.basePath = path.resolve(this.root, path.relative(path.resolve(repositoryRoot), basePath));
        if (!isWithin(this.root, realpathSync(this.basePath)))
            throw new Error('basePath resolves outside repoRoot.');
    }
    relative(file) {
        const absolute = path.resolve(file);
        if (!isWithin(this.root, absolute))
            throw new Error('An alias configuration escapes repoRoot.');
        return path.relative(this.root, absolute).split(path.sep).join('/');
    }
    resolve(file, basePath = this.basePath) {
        if (!file.trim() || file.includes('\0') || file.includes('\\'))
            throw new Error('Alias files must use nonempty relative POSIX paths.');
        if (path.isAbsolute(file))
            throw new Error('Alias files must be relative paths.');
        const absolute = path.resolve(basePath, file);
        this.relative(absolute);
        return absolute;
    }
    isTracked(file) {
        const relative = this.relative(file);
        return this.entries.some((entry) => entry.path === relative);
    }
    // An untracked file installed under a node_modules directory belongs to a dependency. A
    // tracked file is part of the project wherever it lives.
    isDependencyFile(file) {
        return (this.relative(file).split('/').slice(0, -1).includes('node_modules') && !this.isTracked(file));
    }
    // Dependency files are read only while following a TypeScript `extends`; they are never
    // tracked, so they must be regular files that stay inside the repository.
    readDependency(file) {
        const relative = this.relative(file);
        if (!this.isDependencyFile(file))
            throw new Error(`Alias configuration ${relative} is not a dependency package file.`);
        if (!lstatSync(file).isFile() || !isWithin(this.root, realpathSync(file)))
            throw new Error(`Alias configuration ${relative} must be a regular file inside repoRoot.`);
        return readFileSync(file, 'utf8');
    }
    read(file) {
        const relative = this.relative(file);
        const selected = new Set([relative]);
        if (!this.isTracked(file))
            throw new Error(`Alias configuration ${relative} must be tracked.`);
        const diagnostics = selectedEntryDiagnostics(this.entries, selected);
        if (diagnostics.length > 0)
            throw new Error(diagnostics[0].message);
        if (!lstatSync(file).isFile() || !isWithin(this.root, realpathSync(file)))
            throw new Error(`Alias configuration ${relative} must be a regular file inside repoRoot.`);
        return readFileSync(file, 'utf8');
    }
}
