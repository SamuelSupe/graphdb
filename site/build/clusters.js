const disk = `<g stroke="#2854f5" stroke-linejoin="round" stroke-width="1.45">
  <path d="m0 0 20-10 20 10v7L20 17 0 7Z" fill="#aec4ff"/>
  <path d="m0 0 20 10v7L0 7Z" fill="#4b77ff"/>
  <path d="m0 0 20-10 20 10-20 10Z" fill="#edf3ff"/>
  <path d="m4 5 4 2" stroke="white"/>
</g>`;
const node = (x, y, s = 1) => `<g transform="translate(${x} ${y}) scale(${s})">
  ${disk}<g transform="translate(0 -11)">${disk}</g>
  <g transform="translate(0 -22)">${disk}</g></g>`;

export function clusters() {
  return [
    node(24, 49, 1.3),
    `<path d="M50 22 14 44 50 64 86 44Z" fill="none" stroke="#2854f5" stroke-dasharray="3 2"/>
      ${node(36, 29, 0.7)}${node(3, 53, 0.75)}${node(67, 53, 0.75)}`,
    `<path d="M50 19v12m-32 0h64M18 48V31m32 0v17m32 0V31" stroke="#2854f5" fill="none" stroke-width="1.4"/>
      <circle cx="50" cy="14" r="6" fill="#2854f5"/>
      ${node(5, 58, 0.65)}${node(37, 58, 0.65)}${node(69, 58, 0.65)}`,
  ].map(
    (content) => `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 78">${content}</svg>`,
  );
}
