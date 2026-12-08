import { UserManager, WebStorageStateStore, type User } from 'oidc-client-ts'

interface AuthConfig {
  issuer: string
  client_id: string
  rsi_enabled?: boolean
}

export interface Session {
  manager: UserManager
  user: User | null
  rsiEnabled: boolean
}

export async function openSession(): Promise<Session> {
  const response = await fetch('/api/v1/auth/config', { cache: 'no-store' })
  if (!response.ok) throw new Error('无法载入登录配置，请检查控制面连接。')
  const config: AuthConfig = await response.json()
  if (!config.issuer || !config.client_id) throw new Error('控制面未提供 OIDC 登录配置。')
  const redirect = new URL('/', window.location.origin).href
  const manager = new UserManager({
    authority: config.issuer,
    client_id: config.client_id,
    redirect_uri: redirect,
    post_logout_redirect_uri: redirect,
    response_type: 'code',
    scope: 'openid profile',
    automaticSilentRenew: true,
    userStore: new WebStorageStateStore({ store: sessionStorage }),
    stateStore: new WebStorageStateStore({ store: sessionStorage }),
  })

  const query = new URLSearchParams(window.location.search)
  if (query.has('state') && (query.has('code') || query.has('error'))) {
    const callback = window.location.href
    history.replaceState(null, '', window.location.pathname)
    const user = await manager.signinRedirectCallback(callback)
    if (typeof user.state === 'string' && user.state.startsWith('#/')) {
      window.location.hash = user.state
    }
    return { manager, user, rsiEnabled: config.rsi_enabled ?? true }
  }

  const stored = await manager.getUser()
  let user = stored
  if (stored?.expired) {
    try {
      user = stored.refresh_token ? await manager.signinSilent() : null
    } catch {
      await manager.removeUser()
      user = null
    }
  }
  return { manager, user, rsiEnabled: config.rsi_enabled ?? true }
}
