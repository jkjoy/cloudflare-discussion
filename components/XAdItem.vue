<script lang="ts" setup>
import type { AdItemDTO } from '~/types'

const props = withDefaults(defineProps<{
  ad: AdItemDTO
  variant?: 'banner' | 'sidebar'
  preview?: boolean
}>(), {
  variant: 'sidebar',
  preview: false,
})

const safeLink = computed(() => sanitizeAdLink(props.ad.link))
const linkAttrs = computed(() => {
  if (!safeLink.value) {
    return {}
  }
  const openInNewTab = props.ad.openInNewTab !== false
  return {
    href: safeLink.value,
    target: openInNewTab ? '_blank' : undefined,
    rel: openInNewTab ? 'noopener noreferrer sponsored' : 'sponsored',
  }
})
const wrapperTag = computed(() => (safeLink.value ? 'a' : 'div'))
</script>

<template>
  <!-- 文字广告 -->
  <component
    :is="wrapperTag"
    v-if="ad.type === 'text'"
    v-bind="linkAttrs"
    class="group block w-full rounded-lg border border-gray-200/80 dark:border-slate-700/80 bg-white dark:bg-gray-900 shadow-sm transition-all duration-150"
    :class="[
      safeLink ? 'cursor-pointer hover:border-primary/60 hover:shadow' : '',
      variant === 'banner' ? 'px-4 py-2.5' : 'p-3',
    ]"
  >
    <div
      v-if="variant === 'banner'"
      class="flex flex-wrap items-center justify-between gap-2"
    >
      <div class="flex min-w-0 flex-1 flex-wrap items-center gap-x-2.5 gap-y-1">
        <span
          v-if="ad.badge"
          class="inline-flex shrink-0 items-center rounded bg-primary/10 px-1.5 py-0.5 text-[11px] font-medium text-primary"
        >
          {{ ad.badge }}
        </span>
        <span
          v-if="ad.title"
          class="truncate text-sm font-semibold text-gray-800 dark:text-gray-100 group-hover:text-primary transition-colors"
        >
          {{ ad.title }}
        </span>
        <span
          v-if="ad.description"
          class="text-xs text-gray-500 dark:text-gray-400 line-clamp-1"
        >
          {{ ad.description }}
        </span>
      </div>
      <UIcon
        v-if="safeLink"
        name="i-carbon-launch"
        class="size-3.5 shrink-0 text-gray-400 transition-colors group-hover:text-primary"
      />
    </div>

    <div v-else class="space-y-1.5">
      <div class="flex items-start justify-between gap-2">
        <div class="flex min-w-0 items-center gap-1.5">
          <span
            v-if="ad.badge"
            class="inline-flex shrink-0 items-center rounded bg-primary/10 px-1.5 py-0.5 text-[10px] font-medium leading-tight text-primary"
          >
            {{ ad.badge }}
          </span>
          <div class="truncate text-sm font-semibold text-gray-800 dark:text-gray-100 group-hover:text-primary transition-colors">
            {{ ad.title || '赞助推广' }}
          </div>
        </div>
        <UIcon
          v-if="safeLink"
          name="i-carbon-launch"
          class="mt-0.5 size-3.5 shrink-0 text-gray-400 transition-colors group-hover:text-primary"
        />
      </div>
      <p
        v-if="ad.description"
        class="text-xs leading-relaxed text-gray-500 dark:text-gray-400 line-clamp-3"
      >
        {{ ad.description }}
      </p>
    </div>
  </component>

  <!-- 图片广告 -->
  <component
    :is="wrapperTag"
    v-else-if="ad.type === 'image'"
    v-bind="linkAttrs"
    class="group relative block w-full overflow-hidden rounded-lg border border-gray-200/80 dark:border-slate-700/80 bg-white dark:bg-gray-900 shadow-sm transition-all duration-150"
    :class="safeLink ? 'cursor-pointer hover:border-primary/60 hover:shadow' : ''"
  >
    <div class="relative flex items-center justify-center bg-gray-50/70 dark:bg-slate-800/40">
      <img
        :src="ad.imageUrl"
        :alt="ad.title || '广告图片'"
        loading="lazy"
        class="block h-auto max-w-full transition-transform duration-200 group-hover:scale-[1.01]"
        :class="variant === 'banner' ? 'max-h-[160px] w-auto object-contain' : 'w-full max-h-[360px] object-contain'"
      >
      <span
        v-if="ad.badge"
        class="pointer-events-none absolute right-1.5 top-1.5 rounded bg-black/55 px-1.5 py-0.5 text-[10px] leading-none text-white backdrop-blur-sm"
      >
        {{ ad.badge }}
      </span>
    </div>
    <div
      v-if="ad.description"
      class="flex items-center justify-between gap-2 border-t border-gray-100 dark:border-slate-800 px-3 py-1.5 text-xs text-gray-500 dark:text-gray-400"
    >
      <span class="truncate">{{ ad.description }}</span>
      <UIcon v-if="safeLink" name="i-carbon-launch" class="size-3 shrink-0 text-gray-400 group-hover:text-primary" />
    </div>
  </component>

  <!-- 自定义代码 / Google Ads -->
  <div
    v-else-if="ad.type === 'code'"
    class="w-full"
    :class="variant === 'sidebar' ? 'rounded-lg border border-gray-200/80 dark:border-slate-700/80 bg-white dark:bg-gray-900 p-2.5 shadow-sm' : ''"
  >
    <div
      v-if="ad.badge"
      class="mb-1.5 flex items-center justify-between text-[11px] text-gray-400"
    >
      <span>{{ ad.badge }}</span>
    </div>

    <div
      v-if="preview"
      class="rounded border border-dashed border-gray-300 dark:border-slate-600 bg-gray-50 dark:bg-slate-800/60 p-3 text-xs text-gray-500 dark:text-gray-400"
    >
      <div class="mb-1 flex items-center gap-1.5 font-medium text-gray-700 dark:text-gray-200">
        <UIcon name="i-carbon-code" class="size-4 text-primary" />
        <span>{{ ad.title || '自定义代码广告单元' }}</span>
      </div>
      <div class="line-clamp-3 font-mono text-[11px] opacity-80">
        {{ ad.html || '（尚未填写代码）' }}
      </div>
    </div>

    <ClientOnly v-else>
      <XAdCode :html="ad.html || ''" />
    </ClientOnly>
  </div>
</template>
