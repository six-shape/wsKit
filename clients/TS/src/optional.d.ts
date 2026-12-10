declare module '@bokuweb/zstd-wasm' {
  export function init(): Promise<void>
  export function compress(data: Uint8Array, level?: number): Uint8Array | Promise<Uint8Array>
  export function decompress(data: Uint8Array, size: number): Uint8Array | Promise<Uint8Array>
}

declare module 'fzstd' {
  export function decompress(data: Uint8Array): Uint8Array
}
