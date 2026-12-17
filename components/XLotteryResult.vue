<script lang="ts" setup>
import type { LotteryDTO } from '~/types'

const props = withDefaults(defineProps<{
  lotteries: LotteryDTO[]
  showPostLink?: boolean
  canDelete?: boolean
}>(), {
  showPostLink: false,
  canDelete: false,
})

const emit = defineEmits<{
  delete: [lid: string]
}>()

function winnerFloorLink(pid: string, floor: number, page: number) {
  return page > 1 ? `/post/${pid}?page=${page}#${floor}` : `/post/${pid}#${floor}`
}
</script>

<template>
  <div v-if="props.lotteries && props.lotteries.length > 0" class="space-y-3">
    <div
      v-for="lottery in props.lotteries"
      :key="lottery.lid"
      class="rounded-lg border border-amber-200 dark:border-amber-800/70 bg-amber-50/70 dark:bg-amber-950/25 p-3 md:p-4 space-y-3"
    >
      <div class="flex flex-wrap items-start justify-between gap-2">
        <div class="space-y-1 min-w-0">
          <div class="flex flex-wrap items-center gap-2">
            <span class="inline-flex items-center gap-1 text-amber-700 dark:text-amber-300 font-semibold text-sm md:text-base">
              <UIcon name="i-carbon-trophy-filled" class="size-4 shrink-0" />
              <span>开奖公示 · {{ lottery.title }}</span>
            </span>
            <UBadge color="amber" variant="soft" size="xs">
              已开奖 · {{ lottery.actualWinnerCount }} 人中奖
            </UBadge>
            <UBadge v-if="lottery.dedupeByUser" color="gray" variant="soft" size="xs">
              评论去重
            </UBadge>
            <UBadge v-if="lottery.excludeAuthor" color="gray" variant="soft" size="xs">
              排除楼主
            </UBadge>
            <UBadge v-if="lottery.excludePreviousWinners" color="gray" variant="soft" size="xs">
              排除历史中奖
            </UBadge>
          </div>

          <div v-if="props.showPostLink" class="text-sm">
            <span class="text-gray-500 dark:text-gray-400">所属帖子：</span>
            <NuxtLink
              :to="`/post/${lottery.pid}`"
              class="text-blue-600 dark:text-blue-400 hover:underline font-medium"
            >
              {{ lottery.postTitle }}
            </NuxtLink>
          </div>

          <div class="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-gray-500 dark:text-gray-400">
            <span class="inline-flex items-center gap-1">
              <UIcon name="i-carbon-time" class="size-3.5" />
              开奖时间：{{ dateFormat(lottery.createdAt) }}
            </span>
            <span v-if="lottery.operator" class="inline-flex items-center gap-1">
              <UIcon name="i-carbon-user" class="size-3.5" />
              开奖人：
              <NuxtLink :to="`/member/${lottery.operator.username}`" class="text-primary hover:underline font-medium">
                {{ lottery.operator.username }}
              </NuxtLink>
            </span>
            <span>总评论 {{ lottery.totalCommentCount }} 条</span>
            <span>去重有效参与 {{ lottery.participantCount }} 人</span>
          </div>
        </div>

        <UButton
          v-if="props.canDelete"
          color="red"
          variant="soft"
          size="2xs"
          icon="i-carbon-trash-can"
          @click="emit('delete', lottery.lid)"
        >
          删除
        </UButton>
      </div>

      <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
        <div
          v-for="winner in lottery.winners"
          :key="`${lottery.lid}-${winner.uid}`"
          class="flex items-start gap-2.5 rounded-md bg-white/90 dark:bg-gray-900/80 border border-amber-200/80 dark:border-amber-900/60 px-3 py-2"
        >
          <NuxtLink :to="`/member/${winner.username}`" class="shrink-0 mt-0.5">
            <UAvatar
              v-if="winner.avatarUrl || winner.headImg"
              :src="getAvatarUrl(winner.avatarUrl || '', winner.headImg)"
              size="sm"
              :alt="winner.username"
            />
          </NuxtLink>
          <div class="min-w-0 flex-1 space-y-0.5">
            <div class="flex flex-wrap items-center gap-1.5 text-sm">
              <UBadge color="amber" variant="solid" size="xs">
                #{{ winner.floor }}楼
              </UBadge>
              <NuxtLink
                :to="`/member/${winner.username}`"
                class="font-semibold text-gray-800 dark:text-gray-100 hover:text-primary truncate"
              >
                {{ winner.username }}
              </NuxtLink>
              <NuxtLink
                :to="winnerFloorLink(lottery.pid, winner.floor, winner.page)"
                class="ml-auto text-xs text-blue-600 dark:text-blue-400 hover:underline shrink-0"
              >
                查看楼层
              </NuxtLink>
            </div>
            <p v-if="winner.commentPreview" class="text-xs text-gray-500 dark:text-gray-400 line-clamp-1">
              {{ winner.commentPreview }}
            </p>
          </div>
        </div>
      </div>

      <div
        v-if="lottery.note"
        class="text-xs text-amber-900 dark:text-amber-200 bg-amber-100/70 dark:bg-amber-900/30 rounded px-2.5 py-1.5"
      >
        <span class="font-medium">说明：</span>{{ lottery.note }}
      </div>
    </div>
  </div>
</template>
