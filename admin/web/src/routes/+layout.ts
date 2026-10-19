// The console runs in the browser only: its Go handler serves index.html
// for each of its pages. A page's URL may end in "/" or not, so that the
// router keeps the URL whose relative links the handler wrote index.html
// for.
export const ssr = false;
export const trailingSlash = 'ignore';
