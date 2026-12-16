import type * as ts from 'typescript';
import { type PeerLoad } from './optionalPeer.js';
export declare function loadCompilerPeer(): PeerLoad<typeof ts>;
export declare function loadCompiler(feature?: string): typeof ts;
