package com.deabbo.mtgakrpatcher;

interface IUserService {

    // Shizuku가 프로세스를 정리할 때 내부적으로 호출하는 예약 메서드입니다.
    // 이 시그니처와 숫자(16777114)는 반드시 이 그대로 유지하세요. 직접 호출하지 않습니다.
    void destroy() = 16777114;

    /**
     * Raw_CardDatabase / Raw_ClientLocalization 파일의 실제 경로를 찾아 돌려줍니다.
     * 순서: [카드DB 경로 또는 "", 클라이언트DB 경로 또는 ""]
     */
    String[] locateDbPaths() = 1;

    /** remotePath 파일을 읽기 위한 파일 디스크립터. 없는 파일이면 예외가 던져집니다. */
    ParcelFileDescriptor openForRead(String remotePath) = 2;

    /** 같은 폴더에 생성한 임시 파일에만 씁니다. */
    ParcelFileDescriptor openForWrite(String remotePath) = 3;

    /**
     * 게임이 실행 중이면 파일 교체를 중단합니다.
     */
    boolean arenaRunning() = 9;
    void commitWrite(String remotePath, String before, String after) = 5;
    void abortWrite(String remotePath) = 6;
    String[] locateFontPaths() = 7;
    String remoteHash(String path) = 8;
}
