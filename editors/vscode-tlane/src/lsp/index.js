"use strict";

const { createLspClient } = require("./client");
const { normalizeLspMethod, convertLspDiagnostic } = require("./protocol");

module.exports = {
  createLspClient,
  normalizeLspMethod,
  convertLspDiagnostic,
};
