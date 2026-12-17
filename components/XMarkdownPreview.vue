<script lang="ts" setup>
import { MdPreview } from 'md-editor-v3'
import 'md-editor-v3/lib/style.css'
import { transformBilibiliMarkdown } from '~/utils/bilibili'

const props = withDefaults(defineProps<{
  modelValue: string
  editorId: string
  noHighlight?: boolean
}>(), {
  noHighlight: false,
})

const renderedValue = computed(() => transformBilibiliMarkdown(props.modelValue || ''))
</script>

<template>
  <MdPreview :model-value="renderedValue" :editor-id="editorId" no-mermaid no-katex :no-highlight="noHighlight" />
</template>
