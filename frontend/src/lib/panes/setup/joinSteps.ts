import type { JoinProgress } from '../../api/setup';

export const JOIN_STEPS = ['Connecting', 'Downloading', 'Setting up'] as const;
/** The same steps once behind the current one. */
export const JOIN_STEPS_DONE = ['Connected', 'Downloaded', 'Set up'] as const;

/**
 * Which of `JOIN_STEPS` a join is at. A failed attempt stays at the step it had
 * reached: `previous`, or after a page load, the download if some of it is here.
 */
export function joinStep({ stage, percent }: JoinProgress, previous?: number): number {
    switch (stage) {
        case 'connecting':
            return 0;
        case 'downloading':
            return 1;
        case 'importing':
            return 2;
        default:
            return previous ?? (percent === undefined ? 0 : 1);
    }
}
