import { execFile } from 'node:child_process';
export function runGitProcess(arguments_, options) {
    return new Promise((resolve, reject) => {
        execFile(
        // eslint-disable-next-line sonarjs/no-os-command-from-path -- path-command-git-helper; Developer-run tooling invokes the installed git from PATH with array arguments and no shell.
        'git', arguments_, { ...options, shell: false }, (error, stdout, stderr) => {
            if (error) {
                Object.assign(error, { stdout, stderr });
                reject(error);
            }
            else
                resolve({ stdout, stderr });
        });
    });
}
