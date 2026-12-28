<script lang="ts">
    import Banner from '../../primitives/Banner.svelte';
    import Button from '../../Button.svelte';

    interface Props {
        onChange: () => void;
        onDismiss: () => void;
    }

    let { onChange, onDismiss }: Props = $props();
</script>

<!-- What the change costs (other devices pair again) is said in the modal it
     opens, before anything happens. -->
<Banner
    variant="warning"
    title="Change your passphrase"
    subtitle="Protects your files from future quantum computers"
>
    {#snippet action()}
        <div class="flex gap-1">
            <Button icon="i-carbon-password" text="Change" onClick={onChange} />
            <Button icon="i-carbon-close" text="Not now" variant="compact" onClick={onDismiss} />
        </div>
    {/snippet}
</Banner>
