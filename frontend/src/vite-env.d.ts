/// <reference types="vite/client" />

interface ImportMetaEnv {
  /** Issuer of the sign-in service, for example http://localhost:18081/realms/engagehub. Empty keeps the password form. */
  readonly VITE_OIDC_AUTHORITY?: string;
  readonly VITE_OIDC_CLIENT_ID?: string;
}
