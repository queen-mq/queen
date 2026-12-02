// The icons: rings and pipes on a 24 grid, like the letters of the word. One
// weight, a tenth of the icon's size (QIcon.vue and .ico draw it).
export const ICONS = {
  // the pages
  overview: '<path d="M5.6 19A8.4 8.4 0 1 1 18.4 19"/><path d="m11.4 14.2 4.4-4.6"/>',
  queues: '<path d="M4 6.5h16M4 12h16M4 17.5h16"/>',
  streams: '<path d="M4.2 8a2.6 2.6 0 0 1 5.2 0a2.6 2.6 0 0 0 5.2 0a2.6 2.6 0 0 1 5.2 0"/><path d="M4.2 16.6a2.6 2.6 0 0 1 5.2 0a2.6 2.6 0 0 0 5.2 0a2.6 2.6 0 0 1 5.2 0"/>',
  connectors: '<circle cx="6.3" cy="12" r="3.3"/><circle cx="17.7" cy="12" r="3.3"/><path d="M9.6 12h4.8"/>',
  workload: '<path d="M6 20v-7M12 20V5M18 20v-10.5"/>',
  entities: '<circle cx="5.8" cy="6" r="2.2"/><circle cx="5.8" cy="12" r="2.2"/><circle cx="5.8" cy="18" r="2.2"/><path d="M10.6 6h9.9M10.6 12h9.9M10.6 18h7"/>',
  state: '<circle cx="7.4" cy="12" r="4.2"/><path d="M11.6 12h9M16.2 12v3.6M19.5 12v4.6"/>',
  cluster: '<circle cx="12" cy="5.4" r="3"/><circle cx="5.2" cy="17.8" r="3"/><circle cx="18.8" cy="17.8" r="3"/><path d="M10 9.1 7.2 14.1M14 9.1l2.8 5M9.4 17.8h5.2"/>',
  settings: '<path d="M3 7.5h8.2M17.8 7.5H21M3 16.5h3.2M12.8 16.5H21"/><circle cx="14.5" cy="7.5" r="3"/><circle cx="9.5" cy="16.5" r="3"/>',
  menu: '<path d="M4 8h16M4 16h16"/>',

  // the things they hold
  dlq: '<circle cx="12" cy="12" r="7"/><path d="M5.2 18.8 18.8 5.2"/>',
  group: '<path d="M2.8 12h5.4M8.2 12l5.6-5M8.2 12l5.6 5" stroke-linejoin="miter"/><circle cx="16.9" cy="5.8" r="2.9"/><circle cx="16.9" cy="18.2" r="2.9"/>',
  message: '<path d="M3.6 6h16.8v12.4H3.6z" stroke-linejoin="miter"/><path d="m4 6.8 8 5.2 8-5.2" stroke-linejoin="miter"/>',
  partition: '<path d="M3.5 12h6M14.5 12h6"/><circle cx="12" cy="12" r="2.6"/>',
  lock: '<circle cx="12" cy="15.4" r="4.6"/><path d="M8.6 12V8.2a3.4 3.4 0 0 1 6.8 0V12"/>',
  needs: '<circle cx="12" cy="12" r="8"/><path d="M12 7.4v5.4M12 14.6v2.4"/>',
  clock: '<circle cx="12" cy="12" r="8"/><path d="M12 7.2V12h4.2" stroke-linejoin="miter"/>',
  user: '<circle cx="12" cy="8" r="3.9"/><path d="M4.8 20c.9-3.9 3.6-5.8 7.2-5.8s6.3 1.9 7.2 5.8"/>',
  key: '<circle cx="7.4" cy="12" r="4.2"/><path d="M11.6 12h9M16.2 12v3.6M19.5 12v4.6"/>',

  // what you do
  search: '<circle cx="10.4" cy="10.4" r="6.2"/><path d="m15 15 5.5 5.5"/>',
  refresh: '<path d="M18.6 8.2A7.4 7.4 0 1 0 19.4 12"/><path d="M19 3.4v5.2h-5.2" stroke-linejoin="miter"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  close: '<path d="M6 6l12 12M18 6 6 18"/>',
  check: '<path d="m4.8 12.6 4.6 4.6L19.4 7.2" stroke-linejoin="miter"/>',
  copy: '<path d="M8.4 8.4h11.2v11.2H8.4z" stroke-linejoin="miter"/><path d="M15.6 8V4.4H4.4v11.2H8" stroke-linejoin="miter"/>',
  sort: '<path d="M8 4.5v14.4M4 15l4 4 4-4M16 19.5V5.1M12 9l4-4 4 4" stroke-linejoin="miter"/>',
  more: '<circle cx="5.5" cy="12" r="1.7"/><circle cx="12" cy="12" r="1.7"/><circle cx="18.5" cy="12" r="1.7"/>',
  // trial 12-02: the Actions menu in the top bar, a bolt ("do"): "+" is a page's New, "•••" its own menu
  actions: '<path d="M12.9 3.2 4.2 13.8H12l-.9 7 8.7-10.6H12z"/>',
  wide: '<path d="M13.8 4.6h5.6v5.6M10.2 19.4H4.6v-5.6" stroke-linejoin="miter"/><path d="m19 5-5.8 5.8M5 19l5.8-5.8"/>',
  narrow: '<path d="M19.4 10.2h-5.6V4.6M4.6 13.8h5.6v5.6" stroke-linejoin="miter"/><path d="m14.2 9.8 5.6-5.6M9.8 14.2l-5.6 5.6"/>',
  push: '<path d="M10.8 18H3.6V5.6h16.8v3.8"/><path d="m4 6.4 8 4.8 8-4.8" stroke-linejoin="miter"/><path d="M17.4 11.8v8M13.4 15.8h8"/>',
  newqueue: '<path d="M3.6 6.5h16.8M3.6 12h7.2M3.6 17.5h7.2"/><path d="M17.4 11.8v8M13.4 15.8h8"/>',
  putkey: '<circle cx="6.6" cy="15.4" r="3.6"/><path d="M10.2 15.4h10.3M16.4 15.4v3.8"/><path d="M17.4 2.6v8M13.4 6.6h8"/>',
  seek: '<path d="M3 17.4h2.6M11.4 17.4H21"/><circle cx="8.5" cy="17.4" r="2.9"/><path d="M20.5 7H5.6M10 2.8 5.6 7l4.4 4.2" stroke-linejoin="miter"/>',
  replay: '<path d="M9.4 4.6 4.6 9.4l4.8 4.8" stroke-linejoin="miter"/><path d="M5.2 9.4h9.2a5.2 5.2 0 0 1 0 10.4H8"/>',
  out: '<path d="M10 4.5H4.5v15H10" stroke-linejoin="miter"/><path d="M9.5 12h10M14.8 6.8 20 12l-5.2 5.2" stroke-linejoin="miter"/>',

  // which way
  down: '<path d="m6.5 9.5 5.5 5.5 5.5-5.5" stroke-linejoin="miter"/>',
  up: '<path d="m6.5 14.5 5.5-5.5 5.5 5.5" stroke-linejoin="miter"/>',
  right: '<path d="m9.5 6.5 5.5 5.5-5.5 5.5" stroke-linejoin="miter"/>',
  left: '<path d="m14.5 6.5-5.5 5.5 5.5 5.5" stroke-linejoin="miter"/>',
  to: '<path d="M3.5 12h15M13 6.5l5.5 5.5-5.5 5.5" stroke-linejoin="miter"/>',

  // the theme
  moon: '<path d="M19.5 14.6A7.8 7.8 0 1 1 9.4 4.5a6.2 6.2 0 0 0 10.1 10.1z"/>',
  soft: '<circle cx="12" cy="12" r="7.5"/><path d="M12 4.5v15"/>',
  sun: '<circle cx="12" cy="12" r="4.2"/><path d="M12 2.5v3M12 18.5v3M2.5 12h3M18.5 12h3M5.3 5.3l2.1 2.1M16.6 16.6l2.1 2.1M5.3 18.7l2.1-2.1M16.6 7.4l2.1-2.1"/>',
  system: '<path d="M3.6 5h16.8v11.4H3.6z" stroke-linejoin="miter"/><path d="M8 20.4h8"/>',
}
