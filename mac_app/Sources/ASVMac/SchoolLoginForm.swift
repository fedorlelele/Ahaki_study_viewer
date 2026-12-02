import ASVData
import SwiftUI

struct SchoolLoginForm: View {
    private enum LoginMethod { case code, password }
    private enum Field: Hashable { case email, code, password }
    @EnvironmentObject private var school: SchoolAI
    @State private var method = LoginMethod.code
    @State private var email = ""
    @State private var code = ""
    @State private var password = ""
    @State private var remember = false
    @FocusState private var focus: Field?
    @AccessibilityFocusState private var accessibleFocus: Field?

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            Picker("ASVのログイン方法", selection: $method) {
                Text("学校メールの確認コード").tag(LoginMethod.code)
                Text("既存のASVパスワード").tag(LoginMethod.password)
            }
            if method == .code, let destination = school.codeDestination {
                Text("送信先　" + destination).textSelection(.enabled)
                TextField("学校メールに届いた6桁の確認コード", text: $code)
                        .studyBoundary(focused: focus == .code)
                    .textContentType(.oneTimeCode).focused($focus, equals: .code)
                    .accessibilityFocused($accessibleFocus, equals: .code)
                    .accessibilityHint("6桁の数字をまとめて入力するか貼り付けます。")
                    .onSubmit(verify)
                keepLogin
                Button("確認コードでログイン", action: verify)
                    .disabled(StudyWebService.schoolCode(code) == nil)
                Button("確認コードを再送") {
                    code = ""
                    Task { await school.requestCode(to: destination); focusOn(.code) }
                }
                Button("メールアドレスを変更") { email = destination; school.cancelCode() }
            } else {
                if method == .code { Text("学校のメールアドレス（@st.spec.ed.jp）に確認コードを送ります。初めての方も利用できます。") }
                TextField("ASVのメールアドレス", text: $email)
                        .studyBoundary(focused: focus == .email)
                    .textContentType(.emailAddress).focused($focus, equals: .email)
                    .accessibilityFocused($accessibleFocus, equals: .email)
                    .onSubmit { if method == .code { requestCode() } else { focusOn(.password) } }
                if method == .code {
                    Button("確認コードをメールで受け取る", action: requestCode).disabled(email.isEmpty)
                } else {
                    SecureField("ASVのパスワード", text: $password)
                        .studyBoundary(focused: focus == .password)
                        .textContentType(.password).focused($focus, equals: .password)
                        .accessibilityFocused($accessibleFocus, equals: .password)
                        .onSubmit(passwordLogin)
                    keepLogin
                    Button("ASVパスワードでログイン", action: passwordLogin).disabled(email.isEmpty || password.isEmpty)
                }
            }
        }
        .onChange(of: method) { _, _ in
            password = ""; code = ""
            school.cancelCode()
            focusOn(.email)
        }
        .onChange(of: school.codeDestination) { _, destination in
            code = ""
            focusOn(destination == nil ? .email : .code)
        }
    }

    private var keepLogin: some View {
        Toggle("このMacで次回もログインする", isOn: $remember)
            .accessibilityHint("共有Macではオフのままにすると、アプリ終了時に学校のログイン情報を破棄します。")
    }

    private func focusOn(_ field: Field) {
        focus = field
        accessibleFocus = field
    }

    private func requestCode() {
        guard !email.isEmpty else { return }
        Task { await school.requestCode(to: email) }
    }

    private func verify() {
        guard let token = StudyWebService.schoolCode(code) else { return }
        code = ""
        Task { await school.verifyCode(token, remember: remember) }
    }

    private func passwordLogin() {
        guard !email.isEmpty, !password.isEmpty else { return }
        let entered = password
        password = ""
        Task { await school.signIn(email: email, password: entered, remember: remember) }
    }
}
