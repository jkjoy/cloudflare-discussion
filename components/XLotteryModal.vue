<script lang="ts" setup>
import { toast } from 'vue-sonner'
import type { LotteryDTO, LotteryPreviewDTO } from '~/types'

const props = withDefaults(defineProps<{
  modelValue: boolean
  pid?: string
  postTitle?: string
  lockPid?: boolean
}>(), {
  pid: '',
  postTitle: '',
  lockPid: false,
})

const emit = defineEmits<{
  'update:modelValue': [value: boolean]
  'drawn': [lottery: LotteryDTO]
}>()

const isOpen = computed({
  get: () => props.modelValue,
  set: (val: boolean) => emit('update:modelValue', val),
})

const form = reactive({
  pid: props.pid || '',
  title: '帖子评论抽奖',
  winnerCount: 1,
  excludeAuthor: true,
  excludePreviousWinners: false,
  publishComment: true,
  note: '',
})

const preview = ref<LotteryPreviewDTO | null>(null)
const previewLoading = ref(false)
const previewError = ref('')
const submitting = ref(false)

async function loadPreview() {
  const targetPid = form.pid.trim()
  if (!targetPid) {
    preview.value = null
    previewError.value = ''
    return
  }

  previewLoading.value = true
  previewError.value = ''
  try {
    const res = await $fetch<{ success: boolean, message?: string, preview?: LotteryPreviewDTO }>('/api/lottery/preview', {
      method: 'POST',
      body: {
        pid: targetPid,
        excludeAuthor: form.excludeAuthor,
        excludePreviousWinners: form.excludePreviousWinners,
      },
    })
    if (!res.success || !res.preview) {
      preview.value = null
      previewError.value = res.message || '加载帖子评论信息失败'
      return
    }
    preview.value = res.preview
    if (res.preview.uniqueParticipants > 0 && form.winnerCount > res.preview.uniqueParticipants) {
      form.winnerCount = res.preview.uniqueParticipants
    }
  }
  catch (error) {
    preview.value = null
    previewError.value = getApiErrorMessage(error, '加载帖子评论信息失败')
  }
  finally {
    previewLoading.value = false
  }
}

watch(isOpen, (open) => {
  if (open) {
    form.pid = props.pid || form.pid
    form.title = '帖子评论抽奖'
    form.winnerCount = 1
    form.excludeAuthor = true
    form.excludePreviousWinners = false
    form.publishComment = true
    form.note = ''
    previewError.value = ''
    if (form.pid.trim()) {
      void loadPreview()
    }
    else {
      preview.value = null
    }
  }
})

watch(() => props.pid, (nextPid) => {
  if (nextPid !== undefined) {
    form.pid = nextPid
  }
})

watch(() => [form.excludeAuthor, form.excludePreviousWinners], () => {
  if (isOpen.value && form.pid.trim()) {
    void loadPreview()
  }
})

async function submitDraw() {
  if (!form.pid.trim()) {
    toast.error('请先指定帖子 ID 或链接')
    return
  }
  if (!form.title.trim()) {
    toast.error('请填写抽奖名称')
    return
  }
  const count = Number(form.winnerCount)
  if (!Number.isInteger(count) || count < 1) {
    toast.error('中奖人数必须为正整数')
    return
  }
  if (preview.value && count > preview.value.uniqueParticipants) {
    toast.error(`有效参与人数仅 ${preview.value.uniqueParticipants} 人，请调整中奖人数`)
    return
  }

  submitting.value = true
  try {
    const res = await $fetch<{ success: boolean, message?: string, lottery?: LotteryDTO }>('/api/lottery/draw', {
      method: 'POST',
      body: {
        pid: form.pid.trim(),
        title: form.title.trim(),
        winnerCount: count,
        excludeAuthor: form.excludeAuthor,
        excludePreviousWinners: form.excludePreviousWinners,
        publishComment: form.publishComment,
        note: form.note.trim(),
      },
    })
    if (!res.success || !res.lottery) {
      toast.error(res.message || '开奖失败')
      return
    }
    toast.success(res.message || '开奖成功')
    emit('drawn', res.lottery)
    isOpen.value = false
  }
  catch (error) {
    toast.error(getApiErrorMessage(error, '开奖失败'))
  }
  finally {
    submitting.value = false
  }
}
</script>

<template>
  <UModal v-model="isOpen" :ui="{ width: 'sm:max-w-lg' }">
    <UCard>
      <template #header>
        <div class="flex items-center justify-between">
          <div class="flex items-center gap-2 font-semibold text-base">
            <UIcon name="i-carbon-gift" class="size-5 text-amber-500" />
            <span>发起帖子楼层抽奖</span>
          </div>
          <UButton color="gray" variant="ghost" icon="i-carbon-close" size="xs" @click="isOpen = false" />
        </div>
      </template>

      <div class="space-y-4">
        <UFormGroup v-if="!props.lockPid" label="指定帖子（帖子 ID 或帖子链接）" required>
          <div class="flex gap-2">
            <UInput
              v-model="form.pid"
              class="flex-1"
              placeholder="输入帖子 pid 或完整链接，例如 /post/p123..."
              @keydown.enter.prevent="loadPreview"
            />
            <UButton
              color="white"
              icon="i-carbon-search"
              :loading="previewLoading"
              @click="loadPreview"
            >
              查询
            </UButton>
          </div>
        </UFormGroup>

        <div
          v-if="previewLoading"
          class="rounded-md bg-gray-50 dark:bg-gray-800/70 p-3 text-xs text-gray-500 flex items-center gap-2"
        >
          <UIcon name="i-carbon-renew" class="size-4 animate-spin" />
          正在统计评论并去重...
        </div>

        <div
          v-else-if="previewError"
          class="rounded-md bg-red-50 dark:bg-red-950/30 border border-red-200 dark:border-red-900 p-3 text-xs text-red-600 dark:text-red-400"
        >
          {{ previewError }}
        </div>

        <div
          v-else-if="preview"
          class="rounded-md bg-amber-50/70 dark:bg-amber-950/25 border border-amber-200 dark:border-amber-800/60 p-3 space-y-1.5 text-xs"
        >
          <div class="font-medium text-gray-800 dark:text-gray-100 line-clamp-1">
            目标帖子：{{ preview.post.title }}
          </div>
          <div class="flex flex-wrap gap-x-3 gap-y-1 text-gray-600 dark:text-gray-300">
            <span>总评论数：<b>{{ preview.totalComments }}</b></span>
            <span>重复评论已去重：<b>{{ preview.duplicateCommentCount }}</b></span>
            <span v-if="preview.excludedAuthorComments > 0">排除楼主评论：<b>{{ preview.excludedAuthorComments }}</b></span>
            <span v-if="preview.excludedPreviousWinnerCount > 0">排除历史中奖：<b>{{ preview.excludedPreviousWinnerCount }}</b> 人</span>
          </div>
          <div class="text-amber-700 dark:text-amber-300 font-semibold">
            当前有效参与人数（按用户去重，取首次楼层）：{{ preview.uniqueParticipants }} 人
          </div>
        </div>

        <UFormGroup label="抽奖名称 / 奖品说明" required>
          <UInput v-model="form.title" maxlength="80" placeholder="例如：一等奖 Cloudflare 周边" />
        </UFormGroup>

        <UFormGroup label="抽取人数" required help="从去重后的有效评论楼层中随机抽取">
          <UInput
            v-model.number="form.winnerCount"
            type="number"
            min="1"
            :max="preview && preview.uniqueParticipants > 0 ? preview.uniqueParticipants : 100"
          />
        </UFormGroup>

        <div class="space-y-2 pt-1">
          <div class="flex items-center gap-2 text-xs text-gray-600 dark:text-gray-300">
            <UIcon name="i-carbon-checkmark-filled" class="size-4 text-green-500 shrink-0" />
            <span>已自动开启<strong>评论去重</strong>（同一用户多次评论仅按最早有效楼层计入一次）</span>
          </div>
          <UCheckbox v-model="form.excludeAuthor" label="排除楼主评论" />
          <UCheckbox
            v-if="preview && preview.previousLotteryCount > 0"
            v-model="form.excludePreviousWinners"
            :label="`排除本帖历史已中奖用户（本帖已开奖 ${preview.previousLotteryCount} 次）`"
          />
          <UCheckbox v-model="form.publishComment" label="同时在帖子评论区发布开奖公示回复" />
        </div>

        <UFormGroup label="领奖 / 备注说明（选填）">
          <UTextarea
            v-model="form.note"
            :rows="2"
            maxlength="300"
            placeholder="例如：请中奖者在 48 小时内站内私信楼主领取奖品"
          />
        </UFormGroup>
      </div>

      <template #footer>
        <div class="flex justify-end gap-2">
          <UButton color="gray" variant="ghost" @click="isOpen = false">
            取消
          </UButton>
          <UButton
            color="amber"
            icon="i-carbon-trophy"
            :loading="submitting"
            :disabled="!preview || preview.uniqueParticipants <= 0"
            @click="submitDraw"
          >
            立即开奖并公示通知
          </UButton>
        </div>
      </template>
    </UCard>
  </UModal>
</template>
