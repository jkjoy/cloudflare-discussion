<script lang="ts" setup>
import { toast } from 'vue-sonner'
import type { PostDTO, UserDTO } from '~/types'

const userinfo = useState<UserDTO>('userinfo', () => ({} as UserDTO))
const config = useRuntimeConfig()
const token = useCookie(config.public.tokenKey)
const route = useRoute()
const state = reactive({
  page: route.query.page ? Number.parseInt(route.query.page as any as string) : 1,
  size: 20,
})

const url = `/api/post/${route.params.pid}`
const { data }: any = await useFetch(url, {
  method: 'POST',
  body: JSON.stringify({
    ...state,
    count: true,
  }),
})

async function reload() {
  const res = await $fetch(url, {
    method: 'POST',
    body: JSON.stringify({
      ...state,
      count: false,
    }),
  })
  data.value = res
}

async function doSupport(pid: string) {
  await $fetch(`/api/post/support?pid=${pid}`, {
    method: 'POST',
  })
  await reload()
}

async function scrollToHashFloor() {
  if (!process.client || !route.hash) {
    return
  }
  await nextTick()
  const target = document.getElementById(route.hash.slice(1))
  target?.scrollIntoView({ behavior: 'smooth', block: 'center' })
}

onMounted(() => {
  void scrollToHashFloor()
})

watch(() => route.fullPath, async () => {
  const page = Number.parseInt(route.query.page as any as string) || 1
  const res = await $fetch(url, {
    method: 'POST',
    body: JSON.stringify({
      page,
      size: state.size,
    }),
  })
  data.value = res
  await scrollToHashFloor()
})

watch(() => state.page, async () => {
  if (state.page === 1) {
    navigateTo(`/post/${route.params.pid}`)
    return
  }
  navigateTo(`?page=${state.page}`)
})

async function toggleFav() {
  await $fetch(`/api/post/fav?pid=${route.params.pid}`, {
    method: 'POST',
  })
  await reload()
  userCardChanged.emit()
}

const post = computed(() => {
  return (data.value as { post: PostDTO }).post
})

const totalComments = computed(() => {
  return post.value._count.comments ?? 0
})

const lotteryModalOpen = ref(false)
const canDrawLottery = computed(() => {
  if (!token.value || !post.value || !userinfo.value?.uid) {
    return false
  }
  if (userinfo.value.status === 'BANNED') {
    return false
  }
  return userinfo.value.role === 'ADMIN' || post.value.uid === userinfo.value.uid
})

const winningTitlesByCid = computed(() => {
  const map = new Map<string, string[]>()
  for (const lottery of post.value?.lotteries ?? []) {
    for (const winner of lottery.winners ?? []) {
      const titles = map.get(winner.cid) || []
      titles.push(lottery.title)
      map.set(winner.cid, titles)
    }
  }
  return map
})

async function onLotteryDrawn() {
  await reload()
  userCardChanged.emit()
}

useSeoMeta({
  title: data.value.success ? post.value.title : data.value.message,
  description: data.value.success ? post.value.content.substring(0, 100) : data.value.message,
  keywords: data.value.success ? post.value.title : data.value.message,
})
const { getAbsoluteUrl } = useAbsoluteUrl()

useHead({
  link: [
    {
      rel: 'canonical',
      href: getAbsoluteUrl(route.path),
    },
  ],
})

const details = ref('')
async function payHide() {
  const res = await $fetch(`/api/post/pay`, {
    method: 'POST',
    body: JSON.stringify({
      pid: route.params.pid,
    }),
  })
  if (res.success) {
    details.value = res.content
  }
  else {
    toast.error(res.content)
  }
}
</script>

<template>
  <div
    v-if="!data.success"
    class="w-full bg-white dark:bg-gray-900 shadow md:rounded-lg md:mt-2 rounded-none relative flex justify-center h-80vh"
  >
    <div class="text-4xl pt-56">
      {{ data.message }}
    </div>
  </div>
  <div v-else class="w-full bg-white dark:bg-gray-900 shadow md:rounded-lg md:mt-2 rounded-none relative">
    <div class="py-2">
      <XPost :show-avatar="true" v-bind="post" @support="doSupport" />
    </div>
    <div class="px-4 pt-2 leading-5 border-t space-y-2 dark:border-slate-700">
      <XMarkdownPreview :model-value="post.content" :editor-id="`pv-${post.pid}`" />
    </div>
    <div v-if="post.hide" class="px-4 pt-2 mt-2 leading-5 border-t space-y-2 dark:border-slate-700">
      <XMarkdownPreview v-if="details" :model-value="details" :editor-id="`pv-${post.pid}`" />
      <div v-else>
        <span class="text-xs">本贴包含隐藏内容，需要{{ post.payPoint }}分 </span>
        <UButton :label="post.canViewHidden ? '查看' : '购买'" @click="payHide" />
      </div>
    </div>

    <div class="px-4 flex justify-end pb-2  items-center space-x-2 my-2">
      <UBadge
        v-if="canDrawLottery"
        color="amber"
        variant="soft"
        size="xs"
        class="flex gap-1 items-center cursor-pointer hover:opacity-80"
        @click="lotteryModalOpen = true"
      >
        <UIcon name="i-carbon-gift" />
        <div>抽奖</div>
      </UBadge>
      <NuxtLink v-if="token && post.uid === userinfo.uid" :to="`/post/new?pid=${post.pid}`">
        <UBadge variant="soft" size="xs" class="flex gap-1 items-center cursor-pointer hover:text-primary/80">
          <UIcon name="i-carbon-edit" />
          <div>编辑</div>
        </UBadge>
      </NuxtLink>
      <UBadge v-if="token" variant="soft" size="xs" class="cursor-pointer hover:text-primary/80" @click="toggleFav">
        <UIcon
          :name="post.fav ? 'i-carbon-favorite-filled' : 'i-carbon-favorite'" class="mr-1"
          :class="[post.fav ? 'text-red-500' : '']"
        />{{ post.fav ? '取消' : '加入' }}收藏
      </UBadge>
    </div>

    <div v-if="post.lotteries && post.lotteries.length > 0" class="px-4 py-3 border-t dark:border-slate-700">
      <XLotteryResult :lotteries="post.lotteries" />
    </div>

    <XAdSlot position="postBottom" variant="banner" class="px-4 py-3 border-t dark:border-slate-700" />

    <div class=" gap-2 divide-y divide-gray-300 dark:divide-gray-700 border-t dark:border-gray-700">
      <XComment
        v-for="(comment, index) in post.comments"
        :id="comment.floor"
        :key="comment.cid"
        v-bind="comment"
        :winning-titles="winningTitlesByCid.get(comment.cid) || []"
        :index="index"
      />
      <UPagination
        v-if="totalComments > state.size" v-model="state.page" size="sm" class="p-4" :to="(page: number) => ({
          query: { page },
        })" :page-count="state.size" :total="totalComments"
      />
    </div>
    <div v-if="userinfo.status === 'NORMAL' && userinfo.point > 0" class="px-0 md:px-4 border-t dark:border-slate-700">
      <XReply :pid="post.pid" @commented="reload" />
    </div>

    <XLotteryModal
      v-model="lotteryModalOpen"
      :pid="post.pid"
      :post-title="post.title"
      lock-pid
      @drawn="onLotteryDrawn"
    />

    <XScrollToolbar />
  </div>
</template>

<style scoped></style>
