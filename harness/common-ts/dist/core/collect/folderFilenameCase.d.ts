import { type FolderFilenameCase } from '../pure/folderFilenameCase.js';
import type { ValidationResult } from '../pure/result.js';
import { type JsonDocumentOptions } from './jsonDocument.js';
export type FolderFilenameCaseOptions = JsonDocumentOptions;
export declare function loadFolderFilenameCase(options?: FolderFilenameCaseOptions): ValidationResult<FolderFilenameCase>;
