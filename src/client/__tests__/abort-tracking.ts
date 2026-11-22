/** An abort controller whose signal counts the `abort` listeners still registered on it directly. */
export interface TrackedAbort {
  controller: AbortController;
  signal: AbortSignal;
  /** `abort` listeners added and neither removed nor already fired as `once`. */
  listeners(): number;
}

/** Track the `abort` listeners registered on one signal, so a test can prove a job released them. */
export function trackedAbort(): TrackedAbort {
  const controller = new AbortController();
  const signal = controller.signal;
  const active = new Map<EventListenerOrEventListenerObject, EventListener>();
  const add = signal.addEventListener.bind(signal);
  const remove = signal.removeEventListener.bind(signal);
  signal.addEventListener = ((
    type: string,
    listener: EventListenerOrEventListenerObject,
    options?: boolean | AddEventListenerOptions,
  ) => {
    if (type !== "abort") return add(type, listener, options);
    if (active.has(listener)) return;
    const once = typeof options === "object" && options.once === true;
    const wrapped = (event: Event) => {
      if (once) active.delete(listener);
      if (typeof listener === "function") listener.call(signal, event);
      else listener.handleEvent(event);
    };
    active.set(listener, wrapped);
    add(type, wrapped, options);
  }) as AbortSignal["addEventListener"];
  signal.removeEventListener = ((
    type: string,
    listener: EventListenerOrEventListenerObject,
    options?: boolean | EventListenerOptions,
  ) => {
    const wrapped = active.get(listener);
    if (type !== "abort" || !wrapped) return remove(type, listener, options);
    active.delete(listener);
    remove(type, wrapped, options);
  }) as AbortSignal["removeEventListener"];
  return { controller, signal, listeners: () => active.size };
}
