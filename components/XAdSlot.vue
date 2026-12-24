<script lang="ts" setup>
import type { AdPosition, SysConfigDTO } from '~/types'

const props = defineProps<{
  position: AdPosition
  variant?: 'banner' | 'sidebar'
}>()

const global = useGlobalConfig()

const resolvedVariant = computed<'banner' | 'sidebar'>(() => {
  if (props.variant) {
    return props.variant
  }
  return props.position === 'sidebarTop' || props.position === 'sidebarBottom'
    ? 'sidebar'
    : 'banner'
})

const visibleAds = computed(() => {
  const sysConfig = global.value?.sysConfig as SysConfigDTO | undefined
  const ads = sysConfig?.ads
  if (!ads || ads.enabled === false || !Array.isArray(ads.items)) {
    return []
  }
  return ads.items.filter(item => item.position === props.position && isAdItemRenderable(item))
})

const useMultiColumnBanner = computed(() => {
  if (resolvedVariant.value !== 'banner') {
    return false
  }
  const nonCodeCount = visibleAds.value.filter(item => item.type !== 'code').length
  return nonCodeCount >= 2
})
</script>

<template>
  <div
    v-if="visibleAds.length > 0"
    class="ad-slot w-full"
    :class="[
      resolvedVariant === 'sidebar'
        ? 'space-y-3'
        : useMultiColumnBanner
          ? 'grid grid-cols-1 md:grid-cols-2 gap-3'
          : 'space-y-3',
    ]"
    :data-ad-position="position"
  >
    <div
      v-for="ad in visibleAds"
      :key="ad.id"
      :class="useMultiColumnBanner && ad.type === 'code' ? 'md:col-span-2' : ''"
    >
      <XAdItem :ad="ad" :variant="resolvedVariant" />
    </div>
  </div>
</template>
