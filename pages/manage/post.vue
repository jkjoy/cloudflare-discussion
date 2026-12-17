<script lang="ts" setup>
import { toast } from 'vue-sonner'
import type { PostDTO } from '~/types'

useHead({
  title: '帖子管理',
})
const route = useRoute()
definePageMeta({
  layout: 'backend',
})

const state = reactive({
  page: Number.parseInt(route.query.page as any as string) || 1,
  size: 20,
  begin: undefined,
  end: undefined,
  username: '',
})

const columns = [{
  key: 'author.avatarUrl',
  label: '头像',
}, {
  key: 'author.username',
  label: '用户名称',
}, {
  key: 'title',
  label: '帖子标题',
}, {
  key: 'tags',
  label: '标签',
}, {
  key: '_count.comments',
  label: '评论数量',
}, {
  key: 'point',
  label: '积分',
}, {
  key: 'createdAt',
  label: '创建时间',
}, {
  key: 'actions',
}]

interface PostListResponse {
  success: boolean
  message?: string
  posts?: PostDTO[]
  total?: number
}

const {
  data: postListRes,
  pending,
  errorMessage,
  execute: reload,
} = useApiRequest(() => $fetch<PostListResponse>('/api/manage/post/postList', {
  method: 'POST',
  body: state,
}), '帖子列表加载失败')

async function doRemove(row: PostDTO) {
  try {
    assertApiSuccess(await $fetch(`/api/manage/post/delete?pid=${row.pid}`, {
      method: 'POST',
    }), '删除帖子失败')
    toast.success('操作成功')
    await reload()
  }
  catch (error) {
    toast.error(getApiErrorMessage(error, '删除帖子失败'))
  }
}
async function togglePin(row: PostDTO) {
  try {
    assertApiSuccess(await $fetch(`/api/manage/post/togglePin?pid=${row.pid}`, {
      method: 'POST',
    }), '更新置顶状态失败')
    toast.success('操作成功')
    await reload()
  }
  catch (error) {
    toast.error(getApiErrorMessage(error, '更新置顶状态失败'))
  }
}

const postList = computed(() => postListRes.value?.posts ?? [])
const total = computed(() => postListRes.value?.total ?? 0)

onMounted(reload)
watch(() => route.query.page, () => {
  state.page = Number.parseInt(String(route.query.page || '1')) || 1
  void reload()
})
</script>

<template>
  <UCard class="flex-1">
    <template #header>
      <div class="max-w-[300px]">
        <div class="space-y-4">
          <UFormGroup label="用户名" name="username">
            <UInput v-model="state.username" />
          </UFormGroup>
          <UButton type="button" @click="reload">
            查询
          </UButton>
        </div>
      </div>
    </template>
    <XManageDataState :pending="pending" :error="errorMessage" @retry="reload">
      <UTable :rows="postList" :columns="columns">
      <template #author.avatarUrl-data="{ row }">
        <NuxtLink :to="`/member/${row.author.username}`">
          <UAvatar :src="getAvatarUrl(row.author.avatarUrl!, row.author.headImg)" size="lg" alt="Avatar" />
        </NuxtLink>
      </template>
      <template #title-data="{ row }">
        <ULink target="_blank" class="text-blue-500 max-w-[300px] line-clamp-3 text-wrap" :to="`/post/${row.pid}`">
          {{ row.title }}
        </ULink>
      </template>
      <template #author.username-data="{ row }">
        <UButton :to="`/member/${row.author.username}`" color="white">
          {{ row.author.username }}
        </UButton>
      </template>
      <template #tags-data="{ row }">
        <div class="space-x-1">
          <UBadge color="gray" variant="solid" class="cursor-pointer hover:bg-gray-100">
            {{ row.tag.name }}
          </UBadge>
        </div>
      </template>
      <template #createdAt-data="{ row }">
        {{ dateFormat(row.createdAt) }}
      </template>
      <template #point-data="{ row }">
        {{ row.point.toFixed(4) }}
      </template>
      <template #actions-data="{ row }">
        <div class="space-x-2">
          <UButton color="amber" variant="soft" :to="`/manage/lottery?pid=${row.pid}`">
            抽奖
          </UButton>
          <UButton color="white" @click="doRemove(row)">
            删除
          </UButton>
          <UButton color="white" @click="togglePin(row)">
            {{ row.pinned ? '取消' : '' }}置顶
          </UButton>
        </div>
      </template>
      </UTable>
    </XManageDataState>
    <template #footer>
      <UPagination
        v-if="total > state.size" v-model="state.page" size="sm" :to="(page: number) => ({
          query: { page },
        })" class="my-2" :page-count="state.size" :total="total"
      />
    </template>
  </UCard>
</template>

<style scoped></style>
