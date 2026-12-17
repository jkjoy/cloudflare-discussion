<script lang="ts" setup>
import type { LotteryDTO, UserDTO } from '~/types'

useHead({
  title: '抽奖公示',
})

const config = useRuntimeConfig()
const token = useCookie(config.public.tokenKey)
const userinfo = useState<UserDTO>('userinfo', () => ({} as UserDTO))
const route = useRoute()

const state = reactive({
  page: Number.parseInt(String(route.query.page || '1')) || 1,
  size: 15,
})

const lotteryModalOpen = ref(false)

const { data: listRes, pending, refresh } = await useFetch<{
  success: boolean
  lotteries?: LotteryDTO[]
  total?: number
  message?: string
}>('/api/lottery/list', {
  method: 'POST',
  body: computed(() => ({
    page: state.page,
    size: state.size,
  })),
})

const lotteries = computed(() => listRes.value?.lotteries ?? [])
const total = computed(() => listRes.value?.total ?? 0)
const canDraw = computed(() => Boolean(token.value && userinfo.value?.status === 'NORMAL'))

watch(() => route.query.page, () => {
  state.page = Number.parseInt(String(route.query.page || '1')) || 1
})

async function onLotteryDrawn() {
  state.page = 1
  await refresh()
}
</script>

<template>
  <div class="w-full bg-white dark:bg-gray-900 shadow md:rounded-lg md:mt-2 rounded-none p-4 space-y-4">
    <div class="flex flex-wrap items-center justify-between gap-2 pb-3 border-b dark:border-slate-700">
      <div class="space-y-0.5">
        <h1 class="text-lg font-semibold flex items-center gap-2 text-gray-800 dark:text-gray-100">
          <UIcon name="i-carbon-trophy-filled" class="size-5 text-amber-500" />
          <span>开奖公示</span>
        </h1>
        <p class="text-xs text-gray-500 dark:text-gray-400">
          所有已开奖的帖子评论楼层抽奖结果均在此公开展示，抽奖自动按用户去重并实时通知中奖人。
        </p>
      </div>

      <UButton
        v-if="canDraw"
        color="amber"
        size="sm"
        icon="i-carbon-gift"
        @click="lotteryModalOpen = true"
      >
        发起抽奖
      </UButton>
    </div>

    <div v-if="pending" class="py-12 text-center text-sm text-gray-400">
      正在加载开奖公示...
    </div>

    <div v-else-if="lotteries.length === 0" class="py-16 text-center space-y-2 text-gray-400">
      <UIcon name="i-carbon-gift" class="size-10 mx-auto opacity-60" />
      <div class="text-sm">
        暂无开奖公示记录
      </div>
    </div>

    <XLotteryResult v-else :lotteries="lotteries" show-post-link />

    <UPagination
      v-if="total > state.size"
      v-model="state.page"
      size="sm"
      class="pt-2"
      :to="(page: number) => ({ query: { page } })"
      :page-count="state.size"
      :total="total"
    />

    <XLotteryModal v-model="lotteryModalOpen" @drawn="onLotteryDrawn" />
  </div>
</template>
