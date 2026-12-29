fn main() {
    slint_build::compile("ui/main.slint").expect("Failed to compile Slint UI");

    #[cfg(target_os = "windows")]
    {
        let mut res = winresource::WindowsResource::new();
        res.set_icon("../../assets/flashdrop.ico");
        res.set("ProductName", "FlashDrop");
        res.set(
            "FileDescription",
            "FlashDrop — Ultra-Fast LAN File Transfer",
        );
        res.set("OriginalFilename", "flashdrop.exe");
        res.compile().expect("Failed to compile Windows resources");
    }
}
