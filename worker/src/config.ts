import type { Env } from './types'
import { clone, deepMerge, escapeHtml, normalizeEmailConfig, randomId } from './utils'
import { first, run } from './db'

const VALID_AD_POSITIONS = new Set(['header', 'sidebarTop', 'sidebarBottom', 'footer', 'postBottom'])
const VALID_AD_TYPES = new Set(['text', 'image', 'code'])

export const defaultAdsConfig = {
  enabled: true,
  googleAdsClientId: '',
  headCode: '',
  adsTxt: '',
  items: [] as Array<{
    id: string
    enabled: boolean
    position: 'header' | 'sidebarTop' | 'sidebarBottom' | 'footer' | 'postBottom'
    type: 'text' | 'image' | 'code'
    title: string
    description: string
    imageUrl: string
    link: string
    badge: string
    html: string
    openInNewTab: boolean
  }>,
}

export const defaultSysConfig = {
  websiteName: '极简论坛',
  websiteUrl: '',
  webBgimage: '',
  websiteKeywords: '极简,论坛,极简论坛',
  websiteDescription: '极简论坛',
  favicon: '',
  pointPerPost: 5,
  pointPerPostByDay: 20,
  pointPerComment: 1,
  pointPerCommentByDay: 20,
  pointPerLikeOrDislike: 1,
  pointPerDaySignInMin: 1,
  pointPerDaySignInMax: 10,
  websiteAnnouncement: '',
  css: '',
  js: '',
  postUrlFormat: {
    type: 'UUID',
    minNumber: 10000,
    dateFormat: 'YYYYMMDDHHmmssSSS',
  },
  invite: false,
  createInviteCodePoint: 100,
  regWithEmailCodeVerify: false,
  email: {
    apiKey: '',
    from: '',
    senderName: '',
    to: '',
  },
  turnstile: {
    siteKey: '',
    secretKey: '',
    enable: false,
  },
  notify: {
    tgBotEnabled: false,
    tgBotToken: '',
    tgBotName: '',
    tgSecret: '',
  },
  upload: {
    imgStrategy: 'r2',
    attachmentStrategy: 'r2',
  },
  ads: clone(defaultAdsConfig),
}

export function normalizeAdsConfig(value: any) {
  const source = value && typeof value === 'object' ? value : {}
  const rawItems = Array.isArray(source.items) ? source.items : []

  const items = rawItems
    .filter((item: any) => item && typeof item === 'object')
    .map((item: any) => {
      const position = VALID_AD_POSITIONS.has(String(item.position))
        ? String(item.position)
        : 'sidebarBottom'
      const type = VALID_AD_TYPES.has(String(item.type))
        ? String(item.type)
        : 'text'

      return {
        id: String(item.id || '').trim() || randomId('ad_'),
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

export function buildHeadAdsHtml(ads: any) {
  if (!ads || ads.enabled === false) {
    return ''
  }

  const parts: string[] = []
  const clientId = String(ads.googleAdsClientId ?? '').trim()
  if (clientId && /^[a-zA-Z0-9_-]+$/.test(clientId)) {
    const safeClientId = escapeHtml(clientId)
    parts.push(`<meta name="google-adsense-account" content="${safeClientId}" data-discussion-head-ads="ssr">`)
    parts.push(`<script async src="https://pagead2.googlesyndication.com/pagead/js/adsbygoogle.js?client=${encodeURIComponent(clientId)}" crossorigin="anonymous" data-discussion-head-ads="ssr"></script>`)
  }

  const headCode = String(ads.headCode ?? '').trim()
  if (headCode) {
    parts.push(headCode)
  }

  if (parts.length === 0) {
    return ''
  }

  return `<meta name="discussion-head-ads-ssr" content="1" data-discussion-head-ads="ssr">\n${parts.join('\n')}`
}

export function normalizeSysConfig(config: any) {
  const normalized = config && typeof config === 'object' ? clone(config) : {}

  delete normalized.enableUploadLocalImage
  delete normalized.s3
  delete normalized.r2
  delete normalized.ForwardUrl
  delete normalized.proxyUrl
  if (normalized.googleRecaptcha && (!normalized.turnstile || typeof normalized.turnstile !== 'object')) {
    normalized.turnstile = normalized.googleRecaptcha
  }
  delete normalized.googleRecaptcha

  if (normalized.notify && typeof normalized.notify === 'object') {
    delete normalized.notify.tgProxyUrl
  }

  normalized.email = normalizeEmailConfig(normalized.email)

  normalized.upload = {
    ...(normalized.upload && typeof normalized.upload === 'object' ? normalized.upload : {}),
    imgStrategy: 'r2',
    attachmentStrategy: 'r2',
  }

  normalized.ads = normalizeAdsConfig(normalized.ads)

  return normalized
}

export async function getSysConfig(env: Env) {
  const row = await first(env, 'SELECT content FROM sys_config WHERE id = 1', [])
  if (!row?.content) {
    await saveSysConfig(env, defaultSysConfig)
    return clone(defaultSysConfig)
  }
  return deepMerge(clone(defaultSysConfig), normalizeSysConfig(JSON.parse(row.content)))
}

export function getPublicSysConfig(config: any) {
  const publicConfig = clone(config)

  if (publicConfig.turnstile && typeof publicConfig.turnstile === 'object') {
    publicConfig.turnstile = {
      ...publicConfig.turnstile,
      secretKey: '',
    }
  }

  publicConfig.email = null

  if (publicConfig.notify && typeof publicConfig.notify === 'object') {
    publicConfig.notify = {
      ...publicConfig.notify,
      tgBotToken: '',
      tgSecret: '',
    }
  }

  if (publicConfig.ads && typeof publicConfig.ads === 'object') {
    publicConfig.ads = {
      ...publicConfig.ads,
      adsTxt: '',
    }
  }

  return publicConfig
}

export async function saveSysConfig(env: Env, config: any) {
  const merged = deepMerge(clone(defaultSysConfig), normalizeSysConfig(config))
  const exists = await first(env, 'SELECT id FROM sys_config WHERE id = 1', [])
  if (exists) {
    await run(env, 'UPDATE sys_config SET content = ? WHERE id = 1', [JSON.stringify(merged)])
  }
  else {
    await run(env, 'INSERT INTO sys_config (id, content) VALUES (1, ?)', [JSON.stringify(merged)])
  }
}
