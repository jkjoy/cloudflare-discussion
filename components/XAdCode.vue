<script lang="ts" setup>
const props = defineProps<{
  html: string
}>()

const containerRef = ref<HTMLElement | null>(null)

function rebuildNodeWithExecutableScripts(node: Node): Node {
  if (node.nodeType === Node.ELEMENT_NODE && (node as HTMLElement).tagName.toLowerCase() === 'script') {
    const source = node as HTMLScriptElement
    const script = document.createElement('script')
    for (const attr of Array.from(source.attributes)) {
      script.setAttribute(attr.name, attr.value)
    }
    if (source.textContent) {
      script.textContent = source.textContent
    }
    return script
  }

  const clone = node.cloneNode(false)
  for (const child of Array.from(node.childNodes)) {
    clone.appendChild(rebuildNodeWithExecutableScripts(child))
  }
  return clone
}

function mountHtml() {
  if (!import.meta.client || !containerRef.value) {
    return
  }

  const container = containerRef.value
  container.innerHTML = ''

  const code = String(props.html || '').trim()
  if (!code) {
    return
  }

  const template = document.createElement('template')
  template.innerHTML = code

  const fragment = document.createDocumentFragment()
  for (const child of Array.from(template.content.childNodes)) {
    fragment.appendChild(rebuildNodeWithExecutableScripts(child))
  }

  container.appendChild(fragment)
}

onMounted(mountHtml)

watch(() => props.html, () => {
  void nextTick(mountHtml)
})

onBeforeUnmount(() => {
  if (containerRef.value) {
    containerRef.value.innerHTML = ''
  }
})
</script>

<template>
  <div ref="containerRef" class="ad-code-slot w-full overflow-x-auto" />
</template>
