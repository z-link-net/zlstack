//! 编译期构建选项见证：为运行时代码暴露后端选择。
const options = @import("build_options");

pub const backend = options.backend;
