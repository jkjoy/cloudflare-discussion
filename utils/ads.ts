import type { AdItemDTO, AdPosition, AdType, AdsConfigDTO } from '~/types'

export interface AdPositionMeta {
  value: AdPosition
  label: string
  description: string
  variant: 'banner' | 'sidebar'
}

export interface AdTypeMeta {
  value: AdType
  label: string
  description: string
  icon: string
}

export const AD_POSITION_OPTIONS: AdPositionMeta[] = [
  {
    value: 'header',
    label: '页头广告位',
    description: '位于顶部导航栏下方、主内容区上方，适合横幅图片、文字推广或 Google Ads 顶部横幅',
    variant: 'banner',
  },
  {
    value: 'sidebarTop',
    label: '侧边栏上部',
    description: '位于右侧边栏用户卡片下方、站点公告上方，首屏曝光度高，适合文字、图片或方形广告',
    variant: 'sidebar',
  },
  {
    value: 'sidebarBottom',
    label: '侧边栏下部',
    description: '位于右侧边栏活跃用户卡片下方，适合赞助商展示、文字推荐或侧栏联盟广告',
    variant: 'sidebar',
  },
  {
    value: 'footer',
    label: '页脚广告位',
    description: '位于页面主内容区下方、版权信息上方，适合横幅图片、文字推广或底部联盟广告',
    variant: 'banner',
  },
  {
    value: 'postBottom',
    label: '帖子内容下方',
    description: '位于帖子正文下方、评论区上方，适合阅读后展示的横幅广告或 Google Ads 单元',
    variant: 'banner',
  },
]

export const AD_TYPE_OPTIONS: AdTypeMeta[] = [
  {
    value: 'text',
    label: '文字广告',
    description: '标题 + 简介 + 跳转链接，轻量原生风格',
    icon: 'i-carbon-text-short-paragraph',
  },
  {
    value: 'image',
    label: '图片广告',
    description: '支持图片外链或直接上传图片到 R2',
    icon: 'i-carbon-image',
  },
  {
    value: 'code',
    label: '自定义代码 / Google Ads',
    description: '粘贴 Google AdSense 单元代码或任意 HTML/JS 广告代码',
    icon: 'i-carbon-code',
  },
]

const VALID_POSITIONS = new Set<AdPosition>(['header', 'sidebarTop', 'sidebarBottom', 'footer', 'postBottom'])
const VALID_TYPES = new Set<AdType>(['text', 'image', 'code'])

export function createDefaultAdsConfig(): AdsConfigDTO {
  return {
    enabled: true,
    googleAdsClientId: '',
    headCode: '',
    adsTxt: '',
    items: [],
  }
}

export function createClientAdId() {
  return `ad_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`
}

export function normalizeClientAdsConfig(value?: Partial<AdsConfigDTO> | null): AdsConfigDTO {
  const source = value && typeof value === 'object' ? value : {}
  const rawItems = Array.isArray(source.items) ? source.items : []

  const items: AdItemDTO[] = rawItems
    .filter((item): item is AdItemDTO => Boolean(item && typeof item === 'object'))
    .map((item) => {
      const position = VALID_POSITIONS.has(item.position) ? item.position : 'sidebarBottom'
      const type = VALID_TYPES.has(item.type) ? item.type : 'text'
      return {
        id: String(item.id || '').trim() || createClientAdId(),
        enabled: item.enabled !== false,
        position,
        type,
        title: String(item.title ?? '').trim(),
        description: String(item.description ?? '').trim(),
        imageUrl: String(item.imageUrl ?? '').trim(),
        link: String(item.link ?? '').trim(),
        badge: String(item.badge ?? '').trim(),
        html: String(item.html ?? ''),
        openInNewTab: item.openInNewTab !== false,
      }
    })

  return {
    enabled: source.enabled !== false,
    googleAdsClientId: String(source.googleAdsClientId ?? '').trim(),
    headCode: String(source.headCode ?? ''),
    adsTxt: String(source.adsTxt ?? ''),
    items,
  }
}

export function sanitizeAdLink(link?: string | null) {
  const value = String(link ?? '').trim()
  if (!value) {
    return ''
  }
  if (value.startsWith('/') && !value.startsWith('//')) {
    return value
  }
  if (/^https?:\/\//i.test(value)) {
    return value
  }
  return ''
}

export function isAdItemRenderable(ad: AdItemDTO) {
  if (!ad || ad.enabled === false) {
    return false
  }
  if (ad.type === 'text') {
    return Boolean(ad.title?.trim() || ad.description?.trim())
  }
  if (ad.type === 'image') {
    return Boolean(ad.imageUrl?.trim())
  }
  if (ad.type === 'code') {
    return Boolean(ad.html?.trim())
  }
  return false
}

export function getAdPositionLabel(position: AdPosition) {
  return AD_POSITION_OPTIONS.find(item => item.value === position)?.label || position
}

export function getAdTypeLabel(type: AdType) {
  return AD_TYPE_OPTIONS.find(item => item.value === type)?.label || type
}

export function syncClientHeadAds(ads?: AdsConfigDTO | null) {
  if (typeof document === 'undefined' || !document.head) {
    return
  }

  // Worker 端已在 HTML <head> 中完成注入，避免重复加载 Google Ads / 第三方脚本
  if (document.head.querySelector('meta[name="discussion-head-ads-ssr"]')) {
    return
  }

  const enabled = ads?.enabled !== false
  const clientId = enabled ? String(ads?.googleAdsClientId ?? '').trim() : ''
  const headCode = enabled ? String(ads?.headCode ?? '').trim() : ''
  const signature = `${enabled ? '1' : '0'}|${clientId}|${headCode}`

  if (document.head.dataset.discussionHeadAdsSig === signature) {
    return
  }

  document.head.querySelectorAll('[data-discussion-head-ads="client"]').forEach(el => el.remove())
  document.head.dataset.discussionHeadAdsSig = signature

  if (!enabled) {
    return
  }

  if (clientId && /^[a-zA-Z0-9_-]+$/.test(clientId)) {
    const meta = document.createElement('meta')
    meta.name = 'google-adsense-account'
    meta.content = clientId
    meta.setAttribute('data-discussion-head-ads', 'client')
    document.head.appendChild(meta)

    const script = document.createElement('script')
    script.async = true
    script.src = `https://pagead2.googlesyndication.com/pagead/js/adsbygoogle.js?client=${encodeURIComponent(clientId)}`
    script.crossOrigin = 'anonymous'
    script.setAttribute('data-discussion-head-ads', 'client')
    document.head.appendChild(script)
  }

  if (headCode) {
    const template = document.createElement('template')
    template.innerHTML = headCode
    const nodes = Array.from(template.content.childNodes)
    for (const node of nodes) {
      if (node.nodeType !== Node.ELEMENT_NODE) {
        continue
      }
      const element = node as HTMLElement
      if (element.tagName.toLowerCase() === 'script') {
        const script = document.createElement('script')
        for (const attr of Array.from(element.attributes)) {
          script.setAttribute(attr.name, attr.value)
        }
        if (element.textContent) {
          script.textContent = element.textContent
        }
        script.setAttribute('data-discussion-head-ads', 'client')
        document.head.appendChild(script)
      }
      else {
        const cloned = element.cloneNode(true) as HTMLElement
        cloned.setAttribute('data-discussion-head-ads', 'client')
        document.head.appendChild(cloned)
      }
    }
  }
}
