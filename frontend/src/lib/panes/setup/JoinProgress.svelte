<script lang="ts">
    import { onMount } from 'svelte';
    import SetupPane from '../../SetupPane.svelte';
    import { liveSetupApi, type JoinProgress, type SetupApi } from '../../api/setup';
    import { JOIN_STEPS, JOIN_STEPS_DONE, joinStep } from './joinSteps';
    import { JOIN_POLL_MS, poll } from './poll';

    /**
     * Shown in place of login while the node is on its first join: the accounts
     * arrive with the network's data, so nobody could log in yet. Anyone who can
     * reach the node sees it.
     */
    interface Props {
        api?: SetupApi;
        /** What the caller already knows, to skip a first empty frame. */
        initial?: JoinProgress;
        /** The node is no longer joining. */
        onDone: () => void;
        pollMs?: number;
    }

    let {
        api = liveSetupApi,
        initial = { stage: 'connecting' },
        onDone,
        pollMs = JOIN_POLL_MS,
    }: Props = $props();

    /** A restart or a busy moment misses a poll or two; more is worth saying. */
    const MISSES_SHOWN = 3;

    let progress = $state(initial);
    let step = $state(joinStep(initial));
    let misses = $state(0);

    const title = $derived(
        progress.stage === 'needs_update' ? 'Update needed'
        : progress.stage === 'failed' ? "Couldn't join"
        : 'Joining your network'
    );
    const body = $derived(
        progress.stage === 'needs_update'
            ? 'This device needs a newer version of HopNet to join. Update it, and it will carry on.'
        : progress.stage === 'failed'
            ? "This device couldn't join. Restart HopNet, then enter the mesh code again."
        : "This device is copying the network's data. You can log in when it's done."
    );
    const showSteps = $derived(progress.stage !== 'needs_update' && progress.stage !== 'failed');
    const trouble = $derived(
        misses >= MISSES_SHOWN ? "This device isn't answering. Still trying."
        : progress.stage === 'retrying' ? 'Ran into a problem. Still trying.'
        : ''
    );

    onMount(() => poll(async () => {
        const result = await api.fetchJoinStatus();
        if (!result.ok) {
            misses += 1;
            return false;
        }
        misses = 0;
        if (!result.joining) {
            onDone();
            return true;
        }
        step = joinStep(result.joining, step);
        progress = result.joining;
        return false;
    }, pollMs));
</script>

<SetupPane logoSrc="/hopnet-logo.png" {title} {body}>
    {#snippet features()}
        {#if showSteps}
            <ol class="flex flex-col gap-3 mt-2">
                {#each JOIN_STEPS as name, i}
                    <li
                        class="flex flex-col gap-2"
                        aria-current={i === step ? 'step' : undefined}
                    >
                        <div class="flex items-center gap-2 text-sm">
                            {#if i < step}
                                <div class="i-carbon-checkmark-filled text-green text-base"></div>
                            {:else if i === step}
                                <div class="i-carbon-circle-dash animate-spin text-mauve text-base"></div>
                            {:else}
                                <div class="i-carbon-radio-button text-overlay1 text-base"></div>
                            {/if}
                            <span class={i > step ? 'text-overlay1' : ''}>
                                {i < step ? JOIN_STEPS_DONE[i] : name}
                            </span>
                            {#if i === 1 && step === 1 && progress.percent !== undefined}
                                <span class="text-subtitle ml-auto">{progress.percent}%</span>
                            {/if}
                        </div>
                        {#if i === 1 && step === 1 && progress.percent !== undefined}
                            <div
                                class="w-full bg-surface1 rounded-full h-2"
                                role="progressbar"
                                aria-label="Download"
                                aria-valuemin="0"
                                aria-valuemax="100"
                                aria-valuenow={progress.percent}
                            >
                                <div
                                    class="bg-mauve h-2 rounded-full transition-all duration-300"
                                    style="width: {progress.percent}%"
                                ></div>
                            </div>
                        {/if}
                    </li>
                {/each}
            </ol>
            <!-- Always there, so that a screen reader hears it fill in. -->
            <p class="text-sm text-peach" role="status">{trouble}</p>
            <p class="text-sm text-overlay1">You can close this page.</p>
        {/if}
    {/snippet}
</SetupPane>
