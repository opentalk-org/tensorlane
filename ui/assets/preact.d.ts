export function h(type: any, props?: any, ...children: any[]): any
export function render(vnode: any, parent: Element | Document | ShadowRoot | DocumentFragment): void
export const Fragment: any
export function createContext<T>(defaultValue: T): any
export function useState<S>(initialState: S | (() => S)): [S, (value: S | ((prev: S) => S)) => void]
export function useEffect(effect: () => void | (() => void), deps?: readonly any[]): void
export function useMemo<T>(factory: () => T, deps?: readonly any[]): T
export function useRef<T>(initialValue: T): { current: T }
export function useCallback<T extends Function>(callback: T, deps: readonly any[]): T
export function useContext<T>(context: any): T
export function useReducer<S, A>(reducer: (state: S, action: A) => S, initialState: S): [S, (action: A) => void]
export function html(strings: TemplateStringsArray, ...values: any[]): any
