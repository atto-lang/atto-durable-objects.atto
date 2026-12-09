#pragma once
#include <filesystem>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <stdexcept>
#include <string>

namespace ores::durable {
// Shared trusted local controller guard. The lock inode must remain stable.
// All cooperating worker processes inherit the same open file description.
// It is not a distributed lease, authentication token, or hostile OS sandbox.
// Lock lifetime spans all workers and the SQLite store. Never unlink the
// lock file: unlink/recreate can give two controllers different inodes.
// Trusted local directory only; not safe against hostile path replacement.
class ControllerLockV1 {
    std::string db_;
    int fd_=-1;
public:
    explicit ControllerLockV1(const std::string& db) {
        if(db.empty() || db.find('\0')!=std::string::npos)
            throw std::invalid_argument("invalid controller database path");
        db_=std::filesystem::weakly_canonical(std::filesystem::absolute(db)).string();
        struct stat st{};
        if(::stat(db_.c_str(),&st)==0 && (!S_ISREG(st.st_mode) || st.st_nlink!=1))
            throw std::logic_error("database must be a regular unaliased file");
        const auto lock=db_+".controller.lock";
        fd_=::open(lock.c_str(),O_RDWR|O_CREAT|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK,0600);
        if(fd_<0) throw std::runtime_error("controller lock open failed");
        if(::fstat(fd_,&st)!=0 || !S_ISREG(st.st_mode) || st.st_nlink!=1 ||
           st.st_uid!=::geteuid() || (st.st_mode & 0077)!=0 ||
           ::flock(fd_,LOCK_EX|LOCK_NB)!=0) {
            ::close(fd_);fd_=-1;
            throw std::logic_error("controller lock denied");
        }
    }
    ControllerLockV1(const ControllerLockV1&)=delete;
    ControllerLockV1& operator=(const ControllerLockV1&)=delete;
    ~ControllerLockV1(){if(fd_>=0)::close(fd_);}
    const std::string& path() const noexcept {return db_;}
    int fd() const noexcept {return fd_;}
};

} // namespace ores::durable
