/**
 * Runs `ask` over and over until it returns true or the returned function is
 * called. The next call starts `intervalMs` after the last one answered, so a
 * slow node never has two at once.
 */
export function poll(ask: () => Promise<boolean>, intervalMs: number): () => void {
    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    async function run() {
        const done = await ask();
        if (!done && !stopped) timer = setTimeout(run, intervalMs);
    }
    void run();

    return () => {
        stopped = true;
        clearTimeout(timer);
    };
}

export const JOIN_POLL_MS = 2000;
