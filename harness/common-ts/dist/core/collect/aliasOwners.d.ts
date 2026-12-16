import type { AliasSourceFacts } from '../pure/aliasSources.js';
import { AliasFiles } from './AliasFiles.js';
export declare function readTsconfig(files: AliasFiles, file: string): AliasSourceFacts;
export declare function readPackageImports(files: AliasFiles, file: string): AliasSourceFacts;
export declare function readConsumerImports(files: AliasFiles, file: string): AliasSourceFacts;
