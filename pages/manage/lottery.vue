<script lang="ts" setup>
import { toast } from 'vue-sonner'
import type { LotteryDTO } from '~/types'

useHead({
  title: '抽奖管理',
})

definePageMeta({
  layout: 'backend',
})

const route = useRoute()
const state = reactive({
  pid: String(route.query.pid || ''),
  page: Number.parseInt(String(route.query.page || '1')) || 1,
  size: 15,
})

const lotteryModalOpen = ref(false)
const modalPid = ref(String(route.query.pid || ''))

interface LotteryListResponse {
  success: boolean
  message?: string
  lotteries?: LotteryDTO[]
  total?: number
}

const {
  data: lotteryListRes,
  pending,
  errorMessage,
  execute: reload,
} = useApiRequest(() => $fetch<LotteryListResponse>('/api/lottery/list', {
  method: 'POST',
  body: {
    pid: state.pid.trim(),
    page: state.page,
    size: state.size,
  },
}), '抽奖记录加载失败')

const lotteries = computed(() => lotteryListRes.value?.lotteries ?? [])
const total = computed(() => lotteryListRes.value?.total ?? 0)

function openDrawModal(pid?: string) {
  modalPid.value = pid ?? state.pid.trim()
  lotteryModalOpen.value = true
}

async function handleDelete(lid: string) {
  try {
    assertApiSuccess(await $fetch(`/api/manage/lottery/delete?lid=${encodeURIComponent(lid)}`, {
      method: 'POST',
    }), '删除抽奖记录失败')
    toast.success('已删除抽奖记录')
    await reload()
  }
  catch (error) {
    toast.error(getApiErrorMessage(error, '删除抽奖记录失败'))
  }
}

async function onDrawn() {
  state.page = 1
  await reload()
}

onMounted(async () => {
  await reload()
  if (route.query.pid) {
    openDrawModal(String(route.query.pid))
  }
})

watch(() => route.query.page, () => {
  state.page = Number.parseInt(String(route.query.page || '1')) || 1
  void reload()
})
</script>

<template>
  <UCard class="flex-1">
    <template #header>
      <div class="flex flex-wrap items-end justify-between gap-4">
        <div class="flex flex-wrap items-end gap-3">
          <UFormGroup label="按帖子 ID / 链接筛选" name="pid" class="w-[280px]">
            <UInput
              v-model="state.pid"
              placeholder="输入帖子 pid 或链接（留空查全部）"
              @keydown.enter="reload"
            />
          </UFormGroup>
          <UButton type="button" color="white" @click="reload">
            查询
          </UButton>
          <UButton v-if="state.pid" type="button" color="gray" variant="ghost" @click="state.pid = ''; reload()">
            重置
          </UButton>
        </div>

        <UButton color="amber" icon="i-carbon-gift" @click="openDrawModal()">
          从指定帖子发起抽奖
        </UButton>
      </div>
    </template>

    <XManageDataState :pending="pending" :error="errorMessage" @retry="reload">
      <div v-if="lotteries.length === 0" class="py-12 text-center text-sm text-gray-400">
        暂无抽奖公示记录
      </div>
      <XLotteryResult
        v-else
        :lotteries="lotteries"
        show-post-link
        can-delete
        @delete="handleDelete"
      />
    </XManageDataState>

    <template #footer>
      <UPagination
        v-if="total > state.size"
        v-model="state.page"
        size="sm"
        class="my-2"
        :to="(page: number) => ({ query: { ...route.query, page } })"
        :page-count="state.size"
        :total="total"
      />
    </template>

    <XLotteryModal
      v-model="lotteryModalOpen"
      :pid="modalPid"
      @drawn="onDrawn"
    />
  </UCard>
</template>
