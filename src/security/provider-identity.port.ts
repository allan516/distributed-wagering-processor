/** Extension point for a future OIDC provider identity adapter; auth is intentionally optional here. */
export interface ProviderIdentity {
  readonly providerId: string;
  readonly subject: string;
}

export interface ProviderIdentityPort {
  authenticate(authorizationHeader: string | undefined): Promise<ProviderIdentity | undefined>;
}

export const PROVIDER_IDENTITY_PORT = Symbol('PROVIDER_IDENTITY_PORT');
