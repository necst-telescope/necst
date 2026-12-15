/*! Copyright 2026 Fonticons, Inc. - https://webawesome.com/license */
import {
  getBasePath
} from "./chunk.NX2QTWKA.js";
import {
  __glob
} from "./chunk.BDMHJI3Z.js";

// import("./grammars/**/*.js") in ../../node_modules/microlighter/dist/grammar-dependencies.js
var globImport_grammars_js = __glob({
  "./grammars/assembly.js": () => import("./assembly.REF6SVFO.js"),
  "./grammars/astro.js": () => import("./astro.4GEVITZ4.js"),
  "./grammars/bash.js": () => import("./bash.ESTYPIXQ.js"),
  "./grammars/c.js": () => import("./c.UEPZCOZR.js"),
  "./grammars/cpp.js": () => import("./cpp.UGYGRH5J.js"),
  "./grammars/csharp.js": () => import("./csharp.DBEVO6GU.js"),
  "./grammars/css.js": () => import("./css.GIS7UUHK.js"),
  "./grammars/dart.js": () => import("./dart.KBN7AHTP.js"),
  "./grammars/dockerfile.js": () => import("./dockerfile.UZLFJRZZ.js"),
  "./grammars/elixir.js": () => import("./elixir.ALTAXPLH.js"),
  "./grammars/git-diff.js": () => import("./git-diff.VGGERFRH.js"),
  "./grammars/go.js": () => import("./go.NSJGVBKK.js"),
  "./grammars/graphql.js": () => import("./graphql.US5HYAZD.js"),
  "./grammars/heex.js": () => import("./heex.SDMIBMKA.js"),
  "./grammars/html.js": () => import("./html.R62ZZVMA.js"),
  "./grammars/ini.js": () => import("./ini.VB2KCWN2.js"),
  "./grammars/java.js": () => import("./java.UVR4ZVXU.js"),
  "./grammars/javascript.js": () => import("./javascript.PRRAASRK.js"),
  "./grammars/json.js": () => import("./json.FNBTFXFI.js"),
  "./grammars/kotlin.js": () => import("./kotlin.6HAFB6IL.js"),
  "./grammars/lua.js": () => import("./lua.M2FSTVMR.js"),
  "./grammars/markdown.js": () => import("./markdown.WQW4JOYL.js"),
  "./grammars/nginx.js": () => import("./nginx.KFKXW3UE.js"),
  "./grammars/objective-c.js": () => import("./objective-c.OPBM23IC.js"),
  "./grammars/perl.js": () => import("./perl.KF3ABWUV.js"),
  "./grammars/php.js": () => import("./php.XOQN4TXG.js"),
  "./grammars/powershell.js": () => import("./powershell.ZDOPPYM4.js"),
  "./grammars/python.js": () => import("./python.SSHQS5DU.js"),
  "./grammars/r.js": () => import("./r.CTKV4GJP.js"),
  "./grammars/ruby.js": () => import("./ruby.TQRH62SN.js"),
  "./grammars/rust.js": () => import("./rust.JHY6CI2D.js"),
  "./grammars/scss.js": () => import("./scss.IMPWH5LE.js"),
  "./grammars/sql.js": () => import("./sql.7KBOHFMV.js"),
  "./grammars/svelte.js": () => import("./svelte.Y64AQYZS.js"),
  "./grammars/swift.js": () => import("./swift.SUWL4F6J.js"),
  "./grammars/toml.js": () => import("./toml.N3ORJGFY.js"),
  "./grammars/tsx.js": () => import("./tsx.EWQF53NW.js"),
  "./grammars/typescript.js": () => import("./typescript.LEA4RZ6M.js"),
  "./grammars/vue.js": () => import("./vue.UMVUOELT.js"),
  "./grammars/yaml.js": () => import("./yaml.QMQLCXC7.js")
});

// ../../node_modules/microlighter/dist/grammar-dependencies.js
var languageAliases = {
  docker: "dockerfile",
  gql: "graphql",
  js: "javascript",
  jsx: "javascript",
  md: "markdown",
  py: "python",
  rb: "ruby",
  sass: "scss",
  sh: "bash",
  shell: "bash",
  ts: "typescript",
  yml: "yaml",
  zsh: "bash"
};
var normalizeLanguage = (language, aliases = {}) => aliases[language] || languageAliases[language] || language;
var getExternalLanguages = (value) => {
  const languages = /* @__PURE__ */ new Set();
  const visit = (item) => {
    if (Array.isArray(item)) {
      item.forEach(visit);
    } else if (item && typeof item === "object") {
      if (typeof item.include === "string" && !/^[#$]/.test(item.include)) {
        const scope = item.include.split("#")[0];
        const match = scope.match(/^(?:source|text)\.([a-z0-9_-]+)/);
        if (match) languages.add(match[1]);
      }
      Object.values(item).forEach(visit);
    }
  };
  visit(value);
  return languages;
};
var getGrammar = (language) => globImport_grammars_js(`./grammars/${language}.js`).then((module) => module.default).catch(() => null);
var createGrammarLoader = (importLanguage = getGrammar) => {
  const loadingLanguages = /* @__PURE__ */ new Map();
  const grammars = {
    languages: {},
    scopes: /* @__PURE__ */ new Map()
  };
  const loadGrammar = (language) => {
    if (!loadingLanguages.has(language)) {
      const grammarModule = importLanguage(language).then((grammar) => {
        if (grammar) {
          grammars.languages[language] = grammar;
          grammars.scopes.set(grammar.scopeName, grammar);
        }
        return grammar;
      });
      loadingLanguages.set(language, grammarModule);
    }
    return (
      /** @type {Promise<Grammar | null>} */
      loadingLanguages.get(language)
    );
  };
  return async (languages) => {
    const visited = /* @__PURE__ */ new Set();
    let pending = [...new Set(languages)].filter((language) => /^[a-z0-9_-]+$/.test(language));
    while (pending.length) {
      pending.forEach((language) => visited.add(language));
      const loaded = (
        /** @type {Grammar[]} */
        (await Promise.all(pending.map(loadGrammar))).filter(Boolean)
      );
      pending = [...new Set(loaded.flatMap(
        (grammar) => grammar.dependencies || [...getExternalLanguages(grammar)]
      ))].map((language) => normalizeLanguage(language)).filter((language) => !visited.has(language));
    }
    return grammars;
  };
};

// src/components/code-highlighter/grammars.ts
var registry = /* @__PURE__ */ new Map();
var watchedHighlighters = /* @__PURE__ */ new Set();
function importGrammar(name) {
  const grammar = registry.get(name);
  if (grammar) {
    return Promise.resolve(grammar);
  }
  return import(
    /* @vite-ignore */
    getBasePath(`assets/grammars/${name}.js`)
  ).then((module) => module.default ?? null).catch(() => null);
}
var loader = createGrammarLoader(importGrammar);
function preloadCodeGrammars(grammars) {
  for (const [name, grammar] of Object.entries(grammars)) {
    if (!registry.has(name)) {
      registry.set(name, grammar);
    }
  }
}
function watchCodeHighlighter(highlighter) {
  watchedHighlighters.add(highlighter);
}
function unwatchCodeHighlighter(highlighter) {
  watchedHighlighters.delete(highlighter);
}
function loadCodeGrammars(languages) {
  return loader(languages);
}
function registerCodeGrammar(name, grammar) {
  const language = name.toLowerCase();
  registry.set(language, grammar);
  loader = createGrammarLoader(importGrammar);
  watchedHighlighters.forEach((highlighter) => {
    if (highlighter.grammarName === language) {
      highlighter.ensureGrammar();
    }
  });
}

export {
  normalizeLanguage,
  preloadCodeGrammars,
  watchCodeHighlighter,
  unwatchCodeHighlighter,
  loadCodeGrammars,
  registerCodeGrammar
};
