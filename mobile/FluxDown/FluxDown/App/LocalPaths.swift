import Foundation

/// 默认保存目录 `Documents/` 配合 Info.plist `UIFileSharingEnabled` 出现在「文件」App 的
/// 「我的 iPhone › FluxDown」。引擎私有目录由 FluxBridge 独立取得。
enum LocalPaths {
    static var documents: URL {
        FileManager.default.urls(for: .documentDirectory, in: .userDomainMask)[0]
    }

    static func prepare() throws {
        try FileManager.default.createDirectory(at: documents, withIntermediateDirectories: true)
    }

    /// 已完成任务的本机文件 URL。
    static func fileURL(saveDir: String, fileName: String) -> URL {
        URL(fileURLWithPath: saveDir, isDirectory: true).appendingPathComponent(fileName)
    }

    /// 「文件」App 中显示目录：`shareddocuments://` 打开 App 自己 Documents 下的路径。
    static func filesAppURL(forDirectory path: String) -> URL? {
        let encoded = path.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed) ?? path
        return URL(string: "shareddocuments://" + encoded)
    }
}
