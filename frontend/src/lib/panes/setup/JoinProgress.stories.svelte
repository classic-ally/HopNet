<script module lang="ts">
  import { defineMeta } from '@storybook/addon-svelte-csf';
  import JoinProgress from './JoinProgress.svelte';
  import { mockSetupApi } from '../../api/setup.mock';
  import { TRANSPORT_FAILURE, type JoinProgress as Progress } from '../../api/setup';

  const { Story } = defineMeta({
    title: 'Panes/Setup/JoinProgress',
    component: JoinProgress,
    parameters: {
      docs: {
        description: {
          component:
            'Stands in for login while a node is on its first join. Every stage the node can ' +
            'report has a story; "Whole Join" walks through them.'
        }
      }
    }
  });

  const wholeJoin: (Progress | null)[] = [
    { stage: 'connecting' },
    ...[0, 18, 41].map((percent) => ({ stage: 'downloading' as const, percent })),
    { stage: 'retrying', percent: 41 },
    ...[41, 77, 100].map((percent) => ({ stage: 'downloading' as const, percent })),
    { stage: 'importing' },
    { stage: 'importing' },
    null
  ];
</script>

{#snippet template(args)}
  <div class="min-h-screen bg-base p-6 flex items-center justify-center">
    <div class="w-full max-w-md">
      <JoinProgress
        api={mockSetupApi({ joining: args.joining, failWith: args.failWith, latencyMs: 0 })}
        initial={args.joining?.[0] ?? undefined}
        pollMs={args.pollMs}
        onDone={() => console.log('Joined — the real app shows login here')}
      />
    </div>
  </div>
{/snippet}

<Story name="Whole Join" {template} args={{ joining: wholeJoin, pollMs: 1200 }} />

<Story name="Connecting" {template} args={{ joining: [{ stage: 'connecting' }] }} />

<Story name="Downloading" {template} args={{ joining: [{ stage: 'downloading', percent: 62 }] }} />

<Story name="Importing" {template} args={{ joining: [{ stage: 'importing' }] }} />

<Story name="Retrying" {template} args={{ joining: [{ stage: 'retrying', percent: 62 }] }} />

<Story name="Needs Update" {template} args={{ joining: [{ stage: 'needs_update' }] }} />

<Story name="Failed" {template} args={{ joining: [{ stage: 'failed' }] }} />

<Story name="Node Not Answering" {template} args={{ failWith: TRANSPORT_FAILURE, pollMs: 200 }} />
