<script lang="ts" setup>
import { toast } from 'vue-sonner'
import type { AdItemDTO, AdPosition, AdType, AdsConfigDTO } from '~/types'

useHead({
  title: '广告管理',
})

definePageMeta({
  layout: 'backend',
})

const global = useGlobalConfig()

const adsState = reactive<AdsConfigDTO>(createDefaultAdsConfig())
const activePosition = ref<AdPosition>('sidebarTop')
const loading = ref(true)
const loadError = ref('')
const saving = ref(false)
const uploadingImage = ref(false)
const fileInputRef = ref<HTMLInputElement | null>(null)

const modalOpen = ref(false)
const editingId = ref<string | null>(null)

function createEmptyDraft(position: AdPosition, type: AdType = 'text'): AdItemDTO {
  return {
    id: createClientAdId(),
    enabled: true,
    position,
    type,
    title: '',
    description: '',
    imageUrl: '',
    link: '',
    badge: '广告',
    html: '',
    openInNewTab: true,
  }
}

const draft = reactive<AdItemDTO>(createEmptyDraft('sidebarTop', 'text'))

const activePositionMeta = computed(() => {
  return AD_POSITION_OPTIONS.find(item => item.value === activePosition.value) || AD_POSITION_OPTIONS[0]
})

const draftVariant = computed<'banner' | 'sidebar'>(() => {
  return draft.position === 'sidebarTop' || draft.position === 'sidebarBottom' ? 'sidebar' : 'banner'
})

function getItemsByPosition(position: AdPosition) {
  return adsState.items.filter(item => item.position === position)
}

function getEnabledCount(position: AdPosition) {
  return adsState.items.filter(item => item.position === position && item.enabled).length
}

const currentSlotItems = computed(() => getItemsByPosition(activePosition.value))

function applyAds(ads?: Partial<AdsConfigDTO> | null) {
  const normalized = normalizeClientAdsConfig(ads)
  adsState.enabled = normalized.enabled
  adsState.googleAdsClientId = normalized.googleAdsClientId
  adsState.headCode = normalized.headCode
  adsState.adsTxt = normalized.adsTxt || ''
  adsState.items = normalized.items
}

async function loadAdsConfig() {
  loading.value = true
  loadError.value = ''
  try {
    const res = assertApiSuccess(await $fetch<{
      success: boolean
      config?: { ads?: AdsConfigDTO }
      message?: string
    }>('/api/manage/config/get', {
      method: 'POST',
      timeout: 10000,
    }), '广告配置加载失败')
    applyAds(res.config?.ads)
  }
  catch (error) {
    loadError.value = getApiErrorMessage(error, '广告配置加载失败')
  }
  finally {
    loading.value = false
  }
}

onMounted(loadAdsConfig)

async function persistAds(successMessage = '广告配置已保存') {
  if (adsState.googleAdsClientId.trim() && !/^[a-zA-Z0-9_-]+$/.test(adsState.googleAdsClientId.trim())) {
    toast.error('Google AdSense 发布商 ID 格式不正确，例如 ca-pub-1234567890123456')
    return false
  }

  saving.value = true
  try {
    const payload = normalizeClientAdsConfig(adsState)
    const res = assertApiSuccess(await $fetch<{
      success: boolean
      ads?: AdsConfigDTO
      message?: string
    }>('/api/manage/ads/save', {
      method: 'POST',
      body: payload,
    }), '保存广告配置失败')

    if (res.ads) {
      applyAds(res.ads)
    }
    if (global.value?.sysConfig) {
      global.value = {
        ...global.value,
        sysConfig: {
          ...global.value.sysConfig,
          ads: normalizeClientAdsConfig(res.ads || payload),
        },
      }
    }
    if (successMessage) {
      toast.success(successMessage)
    }
    return true
  }
  catch (error) {
    toast.error(getApiErrorMessage(error, '保存广告配置失败'))
    return false
  }
  finally {
    saving.value = false
  }
}

function openCreateModal(type: AdType = 'text', position: AdPosition = activePosition.value) {
  editingId.value = null
  Object.assign(draft, createEmptyDraft(position, type))
  modalOpen.value = true
}

function openEditModal(item: AdItemDTO) {
  editingId.value = item.id
  Object.assign(draft, {
    id: item.id,
    enabled: item.enabled !== false,
    position: item.position,
    type: item.type,
    title: item.title || '',
    description: item.description || '',
    imageUrl: item.imageUrl || '',
    link: item.link || '',
    badge: item.badge ?? '',
    html: item.html || '',
    openInNewTab: item.openInNewTab !== false,
  })
  modalOpen.value = true
}

function validateDraft() {
  if (draft.link && draft.link.trim() && !sanitizeAdLink(draft.link)) {
    toast.error('跳转链接必须以 http://、https:// 或 / 开头')
    return false
  }
  if (draft.type === 'text') {
    if (!draft.title.trim() && !draft.description?.trim()) {
      toast.error('文字广告请至少填写标题或简介')
      return false
    }
  }
  else if (draft.type === 'image') {
    if (!draft.imageUrl?.trim()) {
      toast.error('图片广告请填写图片地址或上传图片')
      return false
    }
  }
  else if (draft.type === 'code') {
    if (!draft.html?.trim()) {
      toast.error('自定义代码广告请填写 HTML / 脚本代码')
      return false
    }
  }
  return true
}

async function submitDraft() {
  if (!validateDraft()) {
    return
  }

  const nextItem: AdItemDTO = {
    id: editingId.value || createClientAdId(),
    enabled: draft.enabled !== false,
    position: draft.position,
    type: draft.type,
    title: draft.title.trim(),
    description: (draft.description || '').trim(),
    imageUrl: (draft.imageUrl || '').trim(),
    link: (draft.link || '').trim(),
    badge: (draft.badge || '').trim(),
    html: draft.html || '',
    openInNewTab: draft.openInNewTab !== false,
  }

  const previousItems = adsState.items.map(item => ({ ...item }))

  if (editingId.value) {
    const idx = adsState.items.findIndex(item => item.id === editingId.value)
    if (idx >= 0) {
      adsState.items.splice(idx, 1, nextItem)
    }
    else {
      adsState.items.push(nextItem)
    }
  }
  else {
    adsState.items.push(nextItem)
  }

  const saved = await persistAds(editingId.value ? '广告已更新' : '广告已添加')
  if (!saved) {
    adsState.items = previousItems
    return
  }

  activePosition.value = nextItem.position
  modalOpen.value = false
}

async function toggleItemEnabled(item: AdItemDTO, enabled: boolean) {
  const previous = item.enabled
  item.enabled = enabled
  const saved = await persistAds(enabled ? '已启用该广告' : '已暂停该广告')
  if (!saved) {
    item.enabled = previous
  }
}

async function removeItem(id: string) {
  const previousItems = adsState.items.map(item => ({ ...item }))
  adsState.items = adsState.items.filter(item => item.id !== id)
  const saved = await persistAds('已删除该广告')
  if (!saved) {
    adsState.items = previousItems
  }
}

async function moveItem(item: AdItemDTO, direction: -1 | 1) {
  const sameSlotIndices = adsState.items
    .map((entry, idx) => ({ entry, idx }))
    .filter(x => x.entry.position === item.position)
    .map(x => x.idx)

  const currentPos = sameSlotIndices.findIndex(idx => adsState.items[idx].id === item.id)
  const targetPos = currentPos + direction
  if (currentPos < 0 || targetPos < 0 || targetPos >= sameSlotIndices.length) {
    return
  }

  const previousItems = adsState.items.map(entry => ({ ...entry }))
  const fromIdx = sameSlotIndices[currentPos]
  const toIdx = sameSlotIndices[targetPos]
  const temp = adsState.items[fromIdx]
  adsState.items[fromIdx] = adsState.items[toIdx]
  adsState.items[toIdx] = temp

  const saved = await persistAds('排序已更新')
  if (!saved) {
    adsState.items = previousItems
  }
}

function triggerImageUpload() {
  fileInputRef.value?.click()
}

async function handleImageFileChange(event: Event) {
  const input = event.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) {
    return
  }

  uploadingImage.value = true
  try {
    const form = new FormData()
    form.append('file', file)
    const res = await $fetch<{
      success?: boolean
      filename?: string
      url?: string
      message?: string
    }>('/api/imgs/upload', {
      method: 'POST',
      body: form,
    })

    if (!res?.success) {
      throw new Error(res?.message || '上传失败')
    }
    const imageUrl = (res.filename || res.url || '').trim()
    if (!imageUrl) {
      throw new Error('上传成功但未返回图片地址')
    }
    draft.imageUrl = imageUrl
    toast.success('图片上传成功')
  }
  catch (error) {
    toast.error(getApiErrorMessage(error, '图片上传失败'))
  }
  finally {
    uploadingImage.value = false
    input.value = ''
  }
}

function getTypeBadgeColor(type: AdType) {
  if (type === 'image') return 'blue'
  if (type === 'code') return 'amber'
  return 'emerald'
}

const googleAdsSlotPlaceholder = `<ins class="adsbygoogle"
  style="display:block"
  data-ad-client="ca-pub-xxxxxxxxxxxxxxxx"
  data-ad-slot="1234567890"
  data-ad-format="auto"
  data-full-width-responsive="true"></ins>
<script>
  (adsbygoogle = window.adsbygoogle || []).push({});
<\/script>`
</script>

<template>
  <UCard class="flex-1">
    <template #header>
      <div class="flex flex-wrap items-center justify-between gap-3">
        <div>
          <div class="flex items-center gap-2 text-base font-semibold">
            <UIcon name="i-carbon-bullhorn" class="size-5 text-primary" />
            <span>广告管理</span>
          </div>
          <p class="mt-0.5 text-xs text-gray-500 dark:text-gray-400">
            统一管理 Head 全局代码（Google Ads）、ads.txt 及页头、侧边栏、页脚、帖子底部广告位
          </p>
        </div>

        <div class="flex items-center gap-4">
          <div class="flex items-center gap-2">
            <span class="text-sm text-gray-600 dark:text-gray-300">全站广告开关</span>
            <UToggle v-model="adsState.enabled" />
          </div>
          <UButton :loading="saving" icon="i-carbon-checkmark" @click="persistAds()">
            保存配置
          </UButton>
        </div>
      </div>
    </template>

    <XManageDataState :pending="loading" :error="loadError" @retry="loadAdsConfig">
      <div class="space-y-6">
        <!-- 全局 Head 代码 & Google Ads -->
        <div class="rounded-lg border border-gray-200 dark:border-slate-700 p-4 space-y-4">
          <div class="flex items-center justify-between gap-2">
            <div>
              <h3 class="text-sm font-semibold text-gray-800 dark:text-gray-100">
                Head 全局代码 &amp; Google Ads
              </h3>
              <p class="text-xs text-gray-500 dark:text-gray-400">
                仅在前台页面 &lt;head&gt; 中注入，不会影响管理后台。修改后请点击右上角「保存配置」。
              </p>
            </div>
            <UBadge :color="adsState.enabled ? 'emerald' : 'gray'" variant="soft" size="xs">
              {{ adsState.enabled ? '已启用' : '全局已暂停' }}
            </UBadge>
          </div>

          <div class="grid grid-cols-1 lg:grid-cols-2 gap-4">
            <UFormGroup
              label="Google AdSense 发布商 ID (Client ID)"
              name="googleAdsClientId"
              help="例如 ca-pub-1234567890123456，填写后将自动在 <head> 中注入 google-adsense-account 与 adsbygoogle.js"
            >
              <UInput
                v-model="adsState.googleAdsClientId"
                placeholder="ca-pub-xxxxxxxxxxxxxxxx"
                autocomplete="off"
              />
            </UFormGroup>

            <UFormGroup
              label="ads.txt 内容（可选）"
              name="adsTxt"
              help="保存后可通过站点根目录 /ads.txt 访问，便于 Google AdSense 校验"
            >
              <UTextarea
                v-model="adsState.adsTxt"
                :rows="3"
                class="font-mono text-xs"
                placeholder="google.com, pub-0000000000000000, DIRECT, f08c47fec0942fa0"
              />
            </UFormGroup>
          </div>

          <UFormGroup
            label="自定义 <head> 广告 / 统计脚本代码"
            name="headCode"
            help="可粘贴 Google Ads、Google Tag Manager、第三方广告联盟或站点验证 <meta>/<script> 标签"
          >
            <UTextarea
              v-model="adsState.headCode"
              :rows="4"
              class="font-mono text-xs"
              placeholder="<script async src=&quot;https://example.com/ads.js&quot;></script>"
            />
          </UFormGroup>
        </div>

        <!-- 广告位列表 -->
        <div class="rounded-lg border border-gray-200 dark:border-slate-700 p-4 space-y-4">
          <div class="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h3 class="text-sm font-semibold text-gray-800 dark:text-gray-100">
                页面广告位管理
              </h3>
              <p class="text-xs text-gray-500 dark:text-gray-400">
                每个广告位均可添加多个文字、图片或自定义代码（如 Google AdSense 单元）广告，未配置时前台不占空间。
              </p>
            </div>
            <UButton icon="i-carbon-add" size="sm" @click="openCreateModal('text', activePosition)">
              新增广告
            </UButton>
          </div>

          <!-- 位置切换 -->
          <div class="flex flex-wrap gap-2 border-b border-gray-200 dark:border-slate-700 pb-3">
            <button
              v-for="pos in AD_POSITION_OPTIONS"
              :key="pos.value"
              type="button"
              class="flex items-center gap-1.5 rounded-md px-3 py-1.5 text-sm transition-colors"
              :class="activePosition === pos.value
                ? 'bg-primary text-white shadow-sm'
                : 'bg-gray-100 text-gray-700 hover:bg-gray-200 dark:bg-slate-800 dark:text-gray-200 dark:hover:bg-slate-700'"
              @click="activePosition = pos.value"
            >
              <span>{{ pos.label }}</span>
              <span
                class="rounded-full px-1.5 py-0.2 text-[11px]"
                :class="activePosition === pos.value
                  ? 'bg-white/20 text-white'
                  : 'bg-white/80 text-gray-600 dark:bg-slate-700 dark:text-gray-300'"
              >
                {{ getEnabledCount(pos.value) }}/{{ getItemsByPosition(pos.value).length }}
              </span>
            </button>
          </div>

          <!-- 当前广告位说明 -->
          <div class="flex flex-wrap items-center justify-between gap-2 rounded-md bg-gray-50 dark:bg-slate-800/60 px-3 py-2 text-xs text-gray-600 dark:text-gray-300">
            <span>{{ activePositionMeta.description }}</span>
            <div class="flex items-center gap-1.5">
              <UButton size="xs" color="white" icon="i-carbon-text-short-paragraph" @click="openCreateModal('text', activePosition)">
                文字广告
              </UButton>
              <UButton size="xs" color="white" icon="i-carbon-image" @click="openCreateModal('image', activePosition)">
                图片广告
              </UButton>
              <UButton size="xs" color="white" icon="i-carbon-code" @click="openCreateModal('code', activePosition)">
                自定义代码
              </UButton>
            </div>
          </div>

          <!-- 当前位置广告列表 -->
          <div v-if="currentSlotItems.length === 0" class="rounded-lg border border-dashed border-gray-300 dark:border-slate-700 py-10 text-center">
            <div class="text-sm text-gray-500 dark:text-gray-400">
              「{{ activePositionMeta.label }}」暂无广告
            </div>
            <div class="mt-3 flex justify-center gap-2">
              <UButton size="xs" color="primary" variant="soft" icon="i-carbon-add" @click="openCreateModal('text', activePosition)">
                添加文字广告
              </UButton>
              <UButton size="xs" color="blue" variant="soft" icon="i-carbon-image" @click="openCreateModal('image', activePosition)">
                添加图片广告
              </UButton>
              <UButton size="xs" color="amber" variant="soft" icon="i-carbon-code" @click="openCreateModal('code', activePosition)">
                添加 Google Ads / 代码
              </UButton>
            </div>
          </div>

          <div v-else class="space-y-2.5">
            <div
              v-for="(item, index) in currentSlotItems"
              :key="item.id"
              class="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-gray-200 dark:border-slate-700 bg-white dark:bg-gray-900 p-3"
              :class="!item.enabled ? 'opacity-60' : ''"
            >
              <div class="flex min-w-0 flex-1 items-center gap-3">
                <img
                  v-if="item.type === 'image' && item.imageUrl"
                  :src="item.imageUrl"
                  :alt="item.title || '广告图片'"
                  class="h-12 w-20 shrink-0 rounded border border-gray-200 dark:border-slate-700 object-cover bg-gray-50 dark:bg-slate-800"
                >
                <div
                  v-else
                  class="flex h-11 w-11 shrink-0 items-center justify-center rounded-lg bg-gray-100 dark:bg-slate-800 text-primary"
                >
                  <UIcon
                    :name="item.type === 'code' ? 'i-carbon-code' : item.type === 'image' ? 'i-carbon-image' : 'i-carbon-text-short-paragraph'"
                    class="size-5"
                  />
                </div>

                <div class="min-w-0 flex-1 space-y-0.5">
                  <div class="flex flex-wrap items-center gap-1.5">
                    <UBadge :color="getTypeBadgeColor(item.type)" variant="soft" size="xs">
                      {{ getAdTypeLabel(item.type) }}
                    </UBadge>
                    <UBadge v-if="item.badge" color="gray" variant="subtle" size="xs">
                      {{ item.badge }}
                    </UBadge>
                    <span class="truncate text-sm font-medium text-gray-800 dark:text-gray-100">
                      {{ item.title || (item.type === 'code' ? '未命名代码单元' : item.type === 'image' ? '未命名图片广告' : '未命名文字广告') }}
                    </span>
                  </div>
                  <div class="truncate text-xs text-gray-500 dark:text-gray-400">
                    <template v-if="item.type === 'code'">
                      {{ item.html }}
                    </template>
                    <template v-else>
                      {{ item.description || item.link || item.imageUrl || '无补充说明' }}
                    </template>
                  </div>
                </div>
              </div>

              <div class="flex items-center gap-1.5">
                <UToggle
                  :model-value="item.enabled"
                  @update:model-value="val => toggleItemEnabled(item, val)"
                />
                <UButton
                  size="xs"
                  color="white"
                  icon="i-carbon-arrow-up"
                  :disabled="index === 0 || saving"
                  title="上移"
                  @click="moveItem(item, -1)"
                />
                <UButton
                  size="xs"
                  color="white"
                  icon="i-carbon-arrow-down"
                  :disabled="index === currentSlotItems.length - 1 || saving"
                  title="下移"
                  @click="moveItem(item, 1)"
                />
                <UButton
                  size="xs"
                  color="white"
                  icon="i-carbon-edit"
                  @click="openEditModal(item)"
                >
                  编辑
                </UButton>
                <UButton
                  size="xs"
                  color="red"
                  variant="soft"
                  icon="i-carbon-trash-can"
                  @click="removeItem(item.id)"
                >
                  删除
                </UButton>
              </div>
            </div>
          </div>
        </div>
      </div>
    </XManageDataState>
  </UCard>

  <!-- 新增 / 编辑广告弹窗 -->
  <UModal v-model="modalOpen" :ui="{ width: 'sm:max-w-2xl' }">
    <UCard>
      <template #header>
        <div class="flex items-center justify-between">
          <div class="font-semibold">
            {{ editingId ? '编辑广告' : '新增广告' }}
          </div>
          <UButton color="gray" variant="ghost" icon="i-heroicons-x-mark-20-solid" size="xs" @click="modalOpen = false" />
        </div>
      </template>

      <div class="space-y-4">
        <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
          <UFormGroup label="广告位置" name="position">
            <USelectMenu
              v-model="draft.position"
              :options="AD_POSITION_OPTIONS"
              value-attribute="value"
              option-attribute="label"
            />
          </UFormGroup>

          <UFormGroup label="角标文字（留空不显示）" name="badge">
            <UInput v-model="draft.badge" placeholder="例如：广告 / 赞助 / 推荐" autocomplete="off" />
          </UFormGroup>
        </div>

        <UFormGroup label="广告类型" name="type">
          <div class="grid grid-cols-3 gap-2">
            <button
              v-for="opt in AD_TYPE_OPTIONS"
              :key="opt.value"
              type="button"
              class="flex flex-col items-start rounded-lg border p-2.5 text-left transition-colors"
              :class="draft.type === opt.value
                ? 'border-primary bg-primary/5 text-primary'
                : 'border-gray-200 dark:border-slate-700 hover:border-gray-300 dark:hover:border-slate-600'"
              @click="draft.type = opt.value"
            >
              <div class="flex items-center gap-1.5 text-sm font-medium">
                <UIcon :name="opt.icon" class="size-4" />
                <span>{{ opt.label }}</span>
              </div>
              <span class="mt-1 text-[11px] text-gray-500 dark:text-gray-400">
                {{ opt.description }}
              </span>
            </button>
          </div>
        </UFormGroup>

        <!-- 文字广告表单 -->
        <template v-if="draft.type === 'text'">
          <UFormGroup label="广告标题" name="title" required>
            <UInput v-model="draft.title" placeholder="例如：高性价比云服务器年付特惠" autocomplete="off" />
          </UFormGroup>
          <UFormGroup label="简介 / 副标题（可选）" name="description">
            <UTextarea v-model="draft.description" :rows="2" placeholder="简短描述广告亮点，建议 1~2 行" />
          </UFormGroup>
          <UFormGroup label="跳转链接（可选）" name="link">
            <UInput v-model="draft.link" placeholder="https://example.com" autocomplete="off" />
          </UFormGroup>
        </template>

        <!-- 图片广告表单 -->
        <template v-else-if="draft.type === 'image'">
          <UFormGroup label="图片地址" name="imageUrl" required>
            <div class="flex gap-2">
              <UInput
                v-model="draft.imageUrl"
                class="flex-1"
                placeholder="输入图片 URL 或点击右侧上传到 R2"
                autocomplete="off"
              />
              <input
                ref="fileInputRef"
                type="file"
                accept="image/*"
                class="hidden"
                @change="handleImageFileChange"
              >
              <UButton
                color="white"
                icon="i-carbon-upload"
                :loading="uploadingImage"
                @click="triggerImageUpload"
              >
                上传图片
              </UButton>
            </div>
          </UFormGroup>
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <UFormGroup label="标题 / Alt 描述（可选）" name="title">
              <UInput v-model="draft.title" placeholder="用于图片无障碍描述和后台识别" autocomplete="off" />
            </UFormGroup>
            <UFormGroup label="跳转链接（可选）" name="link">
              <UInput v-model="draft.link" placeholder="https://example.com" autocomplete="off" />
            </UFormGroup>
          </div>
          <UFormGroup label="底部说明文字（可选）" name="description">
            <UInput v-model="draft.description" placeholder="留空则只展示纯图片" autocomplete="off" />
          </UFormGroup>
        </template>

        <!-- 自定义代码表单 -->
        <template v-else>
          <UFormGroup label="备注名称（仅后台显示）" name="title">
            <UInput v-model="draft.title" placeholder="例如：Google AdSense 顶部横幅" autocomplete="off" />
          </UFormGroup>
          <UFormGroup label="HTML / Google Ads 单元代码" name="html" required>
            <UTextarea
              v-model="draft.html"
              :rows="7"
              class="font-mono text-xs"
              :placeholder="googleAdsSlotPlaceholder"
            />
          </UFormGroup>
        </template>

        <div class="flex flex-wrap items-center gap-6 pt-1">
          <div class="flex items-center gap-2">
            <UToggle v-model="draft.enabled" />
            <span class="text-sm text-gray-600 dark:text-gray-300">启用该广告</span>
          </div>
          <div v-if="draft.type !== 'code'" class="flex items-center gap-2">
            <UToggle v-model="draft.openInNewTab" />
            <span class="text-sm text-gray-600 dark:text-gray-300">新窗口打开链接</span>
          </div>
        </div>

        <!-- 实时预览 -->
        <div class="space-y-2 rounded-lg bg-slate-50 dark:bg-slate-800/70 p-3">
          <div class="flex items-center gap-1.5 text-xs font-medium text-gray-500 dark:text-gray-400">
            <UIcon name="i-carbon-view" class="size-3.5" />
            <span>效果预览（{{ getAdPositionLabel(draft.position) }}）</span>
          </div>
          <div :class="draftVariant === 'sidebar' ? 'max-w-[300px]' : 'w-full'">
            <XAdItem :ad="draft" :variant="draftVariant" preview />
          </div>
        </div>
      </div>

      <template #footer>
        <div class="flex justify-end gap-2">
          <UButton color="gray" variant="ghost" @click="modalOpen = false">
            取消
          </UButton>
          <UButton :loading="saving" @click="submitDraft">
            {{ editingId ? '保存修改' : '添加并保存' }}
          </UButton>
        </div>
      </template>
    </UCard>
  </UModal>
</template>
